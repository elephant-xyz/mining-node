import assert from "node:assert/strict";
import { existsSync } from "node:fs";
import { chmod, lstat, readFile, rm, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test, type TestContext } from "node:test";
import { Worker } from "node:worker_threads";
import { TerminalError } from "@restatedev/restate-sdk";
import { and, eq, inArray, ne, sql } from "drizzle-orm";
import {
  county,
  publications,
  records,
  requests,
  steps,
} from "../src/county-schema.ts";
import { createArtifactStore } from "../src/artifact-store.ts";
import { adoptConfig, switchPlan } from "../src/config-change.ts";
import type { CountyPlan } from "../src/county-plan.ts";
import { jobHere } from "../src/county-jobs.ts";
import { deleteInputs, releaseInput } from "../src/input-cleanup.ts";
import type { Cli } from "../src/mortgage-publish.ts";
import {
  createTransformLimiter,
  DRAIN_CONCURRENCY,
  DRAIN_WAVE_RECORDS,
  nextRecords,
} from "../src/record-workflow.ts";
import { cliError, CliTransportError } from "../src/cli-serve.ts";
import { threadsMayWrite } from "../src/county-db.ts";
import {
  transformCli,
  outcome,
  crash,
  type Answer,
  cliFlag,
  countyRows,
  COMMIT_A,
  COMMIT_B,
  drainAll,
  fakeTransformReport,
  openMigratedCounty,
  pinalConfig,
  pinalMeta,
  pinalPlan,
  seedRecords,
  setupSharedNode,
  tmpRoot,
  validateOk,
  watchSyncs,
  writeOwner,
  type HarnessHooks,
} from "./shared-input-harness.ts";

const invalid = {
  command: "validate",
  valid: false,
  data_groups: 1,
  error_count: 1,
};

const from = (archiveId: string) => (o: typeof publications.$inferSelect) =>
  o.lineage.inputArchiveId === archiveId;

async function pinal(
  t: TestContext,
  cli: Cli,
  hooks?: HarnessHooks,
  nodeConfig?: Record<string, unknown>,
  cliVersion?: string,
  countyConfig?: Record<string, unknown>,
) {
  const plan = pinalPlan(COMMIT_A);
  const root = await tmpRoot(t, "record-workflow-");
  const { c, h, ownerFile, runtime } = await setupSharedNode(
    root,
    "pinal",
    {
      ...pinalConfig(join(root, "unused.csv")),
      retryMs: 1000,
      ...countyConfig,
    },
    cli,
    hooks,
    undefined,
    undefined,
    undefined,
    nodeConfig,
    cliVersion,
  );
  t.after(() => runtime.close());
  const db = openMigratedCounty(t, root, plan);
  const rows = countyRows(db);
  return {
    root,
    c,
    h,
    db,
    plan,
    ownerFile,
    seed: (rows: string[], options?: Parameters<typeof seedRecords>[4]) =>
      seedRecords(root, db, plan, rows, options),
    ...rows,
    setStep: (
      id: string,
      transform: string,
      values: Partial<typeof steps.$inferInsert>,
    ) =>
      db
        .update(steps)
        .set(values)
        .where(and(eq(steps.archiveId, id), eq(steps.transformId, transform)))
        .run(),
    zip: (archiveId: string) => join(root, rows.record(archiveId).location),
    releaseState: (archiveId: string) => [
      rows.step(archiveId, "tax").status,
      rows.record(archiveId).cleanupPhase,
      existsSync(join(root, rows.record(archiveId).location)),
    ],
    feed: () => h.invoke("RecordFeeder", plan.fips, "run", { c, plan }),
    drain: () => h.invoke("RecordFeeder", plan.fips, "drain", { c, plan }),
  };
}

test("the feeder runs every transform of each ready record and stores its outputs in order", async (t) => {
  const { cli, calls } = transformCli();
  const n = await pinal(t, cli);
  const ids = await n.seed(["P-1", "P-2", "P-3"]);

  await n.feed();

  assert.equal(calls.length, 9);
  for (const group of ["County", "Tax", "Sales History"]) {
    const outputs = n.outputs(group);
    assert.deepEqual(
      outputs.map((o) => o.position),
      [0, 1, 2],
    );
    assert.deepEqual(
      outputs.map((o) => o.lineage.inputArchiveId).sort(),
      [...ids].sort(),
    );
  }
  for (const id of ids) {
    assert.equal(n.step(id, "tax").status, "completed");
    assert.equal(n.step(id, "tax").attempts, 1);
    assert.equal(n.record(id).runs, 1);
  }
});

test("a drain waits for the county's database without holding up the node", async (t) => {
  if (!threadsMayWrite()) return t.skip("no thread may write");
  let locked = false;
  const { cli } = transformCli(() => {
    if (locked) return;
    locked = true;
    n.db.$client.exec("BEGIN IMMEDIATE");
    // Never comes if the main thread is the one that waits.
    setTimeout(() => n.db.$client.exec("COMMIT"), 300);
  });
  const n = await pinal(t, cli);
  const [id] = await n.seed(["P-1"]);

  await n.drain();

  assert.ok(locked);
  assert.deepEqual(n.releaseState(id), ["completed", "deleted", false]);
});

test("work that waits when the database thread stops is refused, and the next starts a new thread", async (t) => {
  if (!threadsMayWrite()) return t.skip("no thread may write");
  const threads: Worker[] = [];
  const started = (thread: Worker) => void threads.push(thread);
  process.on("worker", started);
  t.after(() => process.off("worker", started));
  let locked = false;
  const { cli } = transformCli(() => {
    if (locked) return;
    locked = true;
    // Until the thread is told to stop it can only wait to store the result.
    n.db.$client.exec("BEGIN IMMEDIATE");
    setTimeout(() => {
      void threads[0].terminate();
      n.db.$client.exec("COMMIT");
    }, 300);
  });
  const n = await pinal(t, cli);
  const [id] = await n.seed(["P-1"]);

  await assert.rejects(n.drain(), {
    message: "The county database thread stopped",
    errorKind: "dependency_unavailable",
  });
  assert.equal(threads.length, 1);
  assert.equal(n.step(id, "tax").status, "ready");

  await n.drain();

  assert.equal(threads.length, 2);
  assert.deepEqual(n.releaseState(id), ["completed", "deleted", false]);
});

test("a drain hands over a failure of the database, and a later one goes on", async (t) => {
  const n = await pinal(t, transformCli().cli);
  const [id] = await n.seed(["P-1"]);
  n.db.$client.exec(
    "CREATE TRIGGER broken BEFORE INSERT ON publications BEGIN SELECT RAISE(ABORT, 'no luck'); END",
  );
  await assert.rejects(n.drain(), /insert into "publications"/);
  assert.equal(n.step(id, "tax").status, "ready");
  n.db.$client.exec("DROP TRIGGER broken");

  await n.drain();

  assert.equal(n.step(id, "tax").status, "completed");
});

test("a temporary failure is retried alone with a growing delay and keeps its siblings' results", async (t) => {
  let failures = 0;
  const { cli, calls } = transformCli((transform, _row, args) =>
    transform === "tax" && failures++ < 4
      ? outcome(args, "retryable", "TEMPORARY_UNAVAILABLE")
      : undefined,
  );
  const n = await pinal(t, cli);
  const [id] = await n.seed(["P-1"]);

  await n.feed();

  assert.deepEqual(calls.toSorted(), [
    "county:P-1",
    "sales_history:P-1",
    ...Array(5).fill("tax:P-1"),
  ]);
  const tax = n.step(id, "tax");
  assert.equal(tax.status, "completed");
  assert.equal(tax.attempts, 5);
  assert.equal(tax.lastError, null);
  assert.equal(tax.nextRetryAt, null);
  // Waits of 1, 2, 4 and 8 seconds.
  assert.ok(tax.updatedAt - n.step(id, "county").updatedAt >= 15000);
  assert.equal(n.outputs("County").length, 1);
});

test("an unexplained failure is rejected after three attempts", async (t) => {
  const { cli, calls } = transformCli((transform) =>
    transform === "tax" ? crash("boom") : undefined,
  );
  const n = await pinal(t, cli);
  const [id] = await n.seed(["P-1"]);

  await n.feed();

  assert.equal(calls.filter((c) => c === "tax:P-1").length, 3);
  const tax = n.step(id, "tax");
  assert.equal(tax.status, "rejected");
  assert.equal(tax.reason, "RETRY_EXHAUSTED");
  assert.equal(tax.unknownAttempts, 3);
  assert.match(tax.lastError!, /boom/);
  assert.equal(n.step(id, "county").status, "completed");
});

test("skips and rejections are final and store no output", async (t) => {
  const { cli, calls } = transformCli((transform, _row, args) =>
    transform === "tax"
      ? outcome(args, "rejected", "NO_HOUSE_NUMBER")
      : transform === "sales_history"
        ? outcome(args, "skipped", "NO_QUALIFYING_SALE")
        : undefined,
  );
  const validated: Cli = async (args, ...rest) =>
    args[0] === "validate"
      ? { ok: false, report: { ...invalid, error_count: 2 } }
      : cli(args, ...rest);
  const n = await pinal(t, validated);
  const [id] = await n.seed(["P-1"]);

  await n.feed();

  assert.equal(calls.length, 3);
  const [county, tax, sales] = ["county", "tax", "sales_history"].map((x) =>
    n.step(id, x),
  );
  assert.equal(county.status, "rejected");
  assert.equal(county.reason, "VALIDATION_FAILED");
  assert.match(county.lastError!, /error_count=2/);
  assert.equal(tax.status, "rejected");
  assert.equal(tax.reason, "NO_HOUSE_NUMBER");
  assert.equal(tax.completedAt, null);
  assert.equal(sales.status, "skipped");
  assert.equal(sales.reason, "NO_QUALIFYING_SALE");
  assert.ok(sales.completedAt);
  for (const group of ["County", "Tax", "Sales History"])
    assert.equal(n.outputs(group).length, 0);
});

test("a blocked transform pauses for every record while the others continue", async (t) => {
  const { cli, calls } = transformCli((transform, _row, args) =>
    transform === "tax"
      ? outcome(args, "blocked", "INCOMPATIBLE_HANDLER")
      : undefined,
  );
  const n = await pinal(t, cli);
  const ids = await n.seed(Array.from({ length: 20 }, (_, i) => "P-" + i));

  await n.feed();

  assert.equal(n.outputs("County").length, 20);
  assert.equal(n.outputs("Sales History").length, 20);
  const statuses = ids.map((id) => n.step(id, "tax").status);
  // One record shows why; the rest wait for the operator.
  assert.equal(statuses.filter((s) => s === "blocked").length, 1);
  assert.equal(statuses.filter((s) => s === "ready").length, 19);
  assert.ok(calls.filter((c) => c.startsWith("tax:")).length <= 8);
});

test("due retries get one place while new records wait, and all places after them", async (t) => {
  const n = await pinal(t, transformCli().cli);
  const due = await n.seed(["due-1", "due-2", "due-3"]);
  n.db
    .update(steps)
    .set({ status: "failed", nextRetryAt: 1, retryAttempt: 1, attempts: 1 })
    .run();
  const fresh = await n.seed(["new-1", "new-2", "new-3"], { firstIndex: 4 });
  const pick = (limit: number, running: string[] = []) =>
    nextRecords(n.db, n.plan, 1, limit, running).map((r) => r.archiveId);

  assert.deepEqual(pick(1, [due[0]]), [fresh[0]]);
  assert.deepEqual(pick(1, [fresh[0]]), [due[0]]);
  assert.deepEqual(pick(9), [due[0], ...fresh, due[1], due[2]]);

  // Retries of the first transform do not hold up those of the others.
  n.setStep(due[2], "tax", { nextRetryAt: 0 });
  assert.deepEqual(pick(1), [due[2]]);

  // Nor does a retry that has to wait because its transform is paused.
  n.setStep(fresh[0], "county", { status: "failed" });
  n.setStep(fresh[1], "county", { status: "blocked" });
  assert.deepEqual(pick(1, [fresh[0]]), [due[2]]);
});

test("after a config change, new records go before old rejects, whose output never replaces a newer one", async (t) => {
  let works = false;
  let moved = false;
  const { cli } = transformCli(async (transform, row, args) => {
    if (!works) return outcome(args, "rejected", "NO_HOUSE_NUMBER");
    if (!moved || transform !== "county") return;
    await writeFile(cliFlag(args, "--output-zip"), "moved:" + row);
    return fakeTransformReport({
      ...pinalMeta(transform),
      dataGroup: "Sales History",
      commit: COMMIT_B,
    });
  });
  const n = await pinal(t, cli);
  const [reject, outdated] = await n.seed(["old", "twice"]);
  await n.drain();
  works = true;
  const [newer] = await n.seed(["twice"], { runId: "run-2" });
  n.db
    .update(records)
    .set({ registeredAt: sql`${records.registeredAt} + 1` })
    .where(eq(records.archiveId, newer))
    .run();
  await n.drain();
  const [fresh] = await n.seed(["new"], { firstIndex: 3 });
  const plan = pinalPlan(COMMIT_B);
  // In its new group this transform has no output yet that could be replaced.
  plan.dataGroups = ["Tax", "Sales History"];
  delete plan.publications.County;
  plan.publications["Sales History"] = ["county", "sales_history"];
  moved = true;
  await adoptConfig(n.db, plan, n.plan);

  assert.equal(nextRecords(n.db, plan, 1, 1)[0].archiveId, fresh);
  await n.h.invoke("RecordFeeder", plan.fips, "drain", { c: n.c, plan });

  assert.deepEqual(
    n
      .outputs("Tax")
      .map((o) => o.lineage.inputArchiveId)
      .toSorted(),
    [newer, fresh, reject].toSorted(),
  );
  assert.equal(n.step(reject, "tax").attempts, 2);
  assert.equal(n.step(outdated, "tax").reason, "SUPERSEDED");
  assert.equal(n.step(outdated, "county").status, "completed");
});

test("a tried record counts as new if one of its steps is, or while an operator's reprocess waits", async (t) => {
  const n = await pinal(t, transformCli().cli);
  const ids = await n.seed(["r", "g", "a", "p", "f"]);
  const [reject, again, asked, partly, fresh] = ids;
  n.db
    .update(steps)
    .set({ attempts: 1, updatedAt: 2 })
    .where(ne(steps.archiveId, fresh))
    .run();
  // It was rejected again and reset by a config change since.
  n.setStep(again, "tax", { reprocessedAt: 1 });
  n.setStep(asked, "tax", { reprocessedAt: 2 });
  n.setStep(partly, "tax", { attempts: 0 });

  assert.deepEqual(
    nextRecords(n.db, n.plan, 1, 5).map((r) => r.archiveId),
    [asked, partly, fresh, reject, again],
  );
});

/** Gives a node a second dataset, last in the manifest: permits, read by tax. */
async function withPermits(
  t: TestContext,
  decide: (row: string) => Promise<void> | void = () => {},
  hooks?: HarnessHooks,
) {
  const { cli } = transformCli(async (transform, row, args) => {
    await decide(row);
    if (transform !== "tax") return;
    await writeFile(cliFlag(args, "--output-zip"), "tx:" + row);
    return fakeTransformReport({
      ...pinalMeta(transform),
      dataset: "permits",
      commit: COMMIT_A,
    });
  });
  const n = await pinal(t, cli, hooks, { transformConcurrency: false });
  n.plan.sources.permits = { mode: "list", host: "permits.pinal.example.org" };
  n.plan.datasets.permits = { sources: ["permits"] };
  n.plan.transforms.tax = { dataset: "permits" };
  const rows = (name: string, count: number) =>
    Array.from({ length: count }, (_, i) => `${name}-${i}`);
  return {
    ...n,
    parcels: (count: number) => n.seed(rows("parcel", count)),
    permits: (count: number) =>
      n.seed(rows("permit", count), { sourceId: "permits" }),
  };
}

test("a dataset's long queue leaves half of the places to the other dataset", async (t) => {
  const started: string[] = [];
  const finish: (() => void)[] = [];
  // The oldest record finishes once all 8 places are taken, so that all take
  // equally long, however busy the machine is.
  const n = await withPermits(t, async (row) => {
    if (started.includes(row)) return;
    started.push(row);
    const finished = new Promise<void>((resolve) => finish.push(resolve));
    if (started.length === 60) for (const end of finish.splice(0)) end();
    else if (finish.length === 8) finish.shift()!();
    await finished;
  });
  await n.parcels(40);
  await n.permits(20);

  await n.feed();

  const permits = (rows: string[]) =>
    rows.filter((row) => row.startsWith("permit")).length;
  assert.equal(permits(started.slice(0, 8)), 4);
  assert.equal(permits(started), 20);
  assert.equal(started.length, 60);
  // With half of the places they are through after 40 of the 60. In a common
  // queue they would be last.
  assert.equal(permits(started.slice(0, 40)), 20);
});

test("killed records do not count as running, so their dataset keeps its places", async (t) => {
  const started: string[] = [];
  let killed: string[] = [];
  const n = await withPermits(
    t,
    (row) => {
      if (!started.includes(row)) started.push(row);
    },
    {
      beforeRun: (service, key) => {
        if (service === "RecordWorkflow" && killed.includes(key.split("~")[0]))
          throw new TerminalError("killed", { errorCode: 409 });
      },
    },
  );
  await n.parcels(40);
  killed = (await n.permits(20)).slice(0, 8);

  await n.feed();

  assert.equal(started.length, 52);
  assert.ok(started.slice(-10).every((row) => row.startsWith("parcel")));
});

test("free places go to the dataset with the fewest running, and to the others once it has nothing to do", async (t) => {
  const n = await withPermits(t);
  const parcels = await n.parcels(40);
  const permits = await n.permits(6);
  const now = Date.parse("2026-12-19T10:00:00Z");
  /** How many of the picked records are permits. */
  const pick = (limit: number, running: string[] = []) => {
    const next = nextRecords(n.db, n.plan, now, limit, running);
    assert.equal(next.length, limit);
    return next.filter((r) => permits.includes(r.archiveId)).length;
  };

  assert.equal(pick(1, [...parcels.slice(0, 4), ...permits.slice(0, 3)]), 1);
  assert.equal(pick(1, [...parcels.slice(0, 3), ...permits.slice(0, 4)]), 0);
  assert.equal(pick(8), 4);

  // Neither old rejects nor due retries of one dataset are held up by another
  // one's new records.
  n.db
    .update(steps)
    .set({ attempts: 1 })
    .where(inArray(steps.archiveId, permits))
    .run();
  assert.equal(pick(8), 4);
  n.db
    .update(steps)
    .set({ status: "failed", nextRetryAt: now })
    .where(inArray(steps.archiveId, permits))
    .run();
  assert.equal(pick(8), 4);

  // A record that two datasets read counts for both.
  n.plan.datasets.sales = { sources: ["assessor"] };
  n.plan.transforms.sales_history = { dataset: "sales" };
  n.db.delete(steps).where(inArray(steps.archiveId, parcels)).run();
  n.db.delete(records).where(inArray(records.archiveId, parcels)).run();
  await n.parcels(40);
  assert.equal(pick(8), 4);

  n.db
    .update(steps)
    .set({ status: "completed" })
    .where(inArray(steps.archiveId, permits.slice(2)))
    .run();
  assert.equal(pick(8), 2);
});

test("a step that runs twice after a crash changes nothing the second time", async (t) => {
  let failed = false;
  const { cli } = transformCli((transform, row, args) => {
    if (transform !== "tax" || row !== "P-2" || failed) return;
    failed = true;
    return outcome(args, "retryable", "TEMPORARY_UNAVAILABLE");
  });
  const n = await pinal(t, cli, {
    repeatRun: (_service, name) => !name.startsWith("transform:"),
  });
  const ids = await n.seed(["P-1", "P-2"]);

  await n.feed();

  for (const group of ["County", "Tax", "Sales History"])
    assert.deepEqual(
      n.outputs(group).map((o) => o.position),
      [0, 1],
    );
  assert.equal(n.step(ids[0], "tax").attempts, 1);
  assert.equal(n.record(ids[0]).runs, 1);
  assert.equal(n.record(ids[1]).runs, 2);
});

test("an output that was already recorded is kept, and a different one is an error", async (t) => {
  // The rejection keeps the input ZIPs.
  const { cli } = transformCli((transform, _row, args) =>
    transform === "sales_history"
      ? outcome(args, "rejected", "NO_HOUSE_NUMBER")
      : undefined,
  );
  const n = await pinal(t, cli);
  const [same, changed] = await n.seed(["P-1", "P-2"]);
  await n.feed();
  // The previous release could stop between recording an output and marking it done.
  n.db.update(steps).set({ status: "ready" }).run();
  n.db
    .update(publications)
    .set({ cliVersion: "2.10.0" })
    .where(
      eq(publications.workId, n.outputs("Tax").find(from(changed))!.workId),
    )
    .run();

  await n.feed();

  for (const group of ["County", "Tax"])
    assert.equal(n.outputs(group).length, 2);
  assert.equal(n.step(same, "tax").status, "completed");
  assert.equal(n.step(changed, "county").status, "completed");
  assert.equal(n.step(changed, "tax").status, "rejected");
  assert.match(
    n.step(changed, "tax").lastError!,
    /Conflicting transform output/,
  );
});

test("nothing is stored when the county changes hands during a run, and the feeder stops", async (t) => {
  let ownerFile = "";
  const { cli, calls } = transformCli(async (transform) => {
    if (transform === "tax" && calls.length <= 3)
      await writeOwner(ownerFile, "studio", 2);
  });
  const n = await pinal(t, cli);
  ownerFile = n.ownerFile;
  const [id] = await n.seed(["P-1"]);

  await n.feed();

  assert.equal(calls.length, 3);
  for (const transform of ["county", "tax", "sales_history"]) {
    assert.equal(n.step(id, transform).status, "ready");
    assert.equal(n.step(id, transform).attempts, 0);
  }
  assert.equal(n.outputs("County").length, 0);

  await writeOwner(ownerFile);
  await n.feed();
  assert.equal(n.step(id, "county").status, "completed");
});

test("results are dropped when the county changes hands just before they are stored", async (t) => {
  let ownerFile = "";
  const { cli } = transformCli();
  const n = await pinal(t, cli, {
    beforeRun: async (_service, _key, name) => {
      if (name === "store-results" && ownerFile)
        await writeOwner(ownerFile, "studio", 2);
    },
  });
  ownerFile = n.ownerFile;
  const [id] = await n.seed(["P-1"]);

  await n.feed();
  assert.equal(n.outputs("County").length, 0);
  assert.equal(n.step(id, "county").status, "ready");
  assert.equal(n.record(id).cleanupPhase, null);

  ownerFile = "";
  await writeOwner(n.ownerFile);
  await n.feed();
  assert.equal(n.outputs("County").length, 1);
});

test("a killed workflow neither stops the feeder nor blocks its own record", async (t) => {
  let killed: string | undefined;
  const { cli } = transformCli();
  const n = await pinal(t, cli, {
    beforeRun: (service, key) => {
      if (service === "RecordWorkflow" && killed && key.startsWith(killed))
        throw new TerminalError("killed", { errorCode: 409 });
    },
  });
  const ids = await n.seed(["P-1", "P-2", "P-3"]);
  killed = ids[0];

  await n.feed();
  assert.equal(n.outputs("Tax").length, 2);
  assert.equal(n.record(ids[0]).runs, 1);

  killed = undefined;
  await n.feed();
  assert.equal(n.outputs("Tax").length, 3);
});

test("an input ZIP is deleted once every reader has completed or skipped and that is synced", async (t) => {
  const { cli } = transformCli((transform, row, args) =>
    transform === "sales_history"
      ? outcome(args, "skipped", "NO_QUALIFYING_SALE")
      : transform === "tax" && row === "P-2"
        ? outcome(args, "rejected", "NO_HOUSE_NUMBER")
        : undefined,
  );
  const n = await pinal(t, cli);
  const [done, rejected] = await n.seed(["P-1", "P-2"]);
  const synced: unknown[] = [];
  watchSyncs(t, () => synced.push(n.releaseState(done)));

  await n.feed();

  assert.deepEqual(synced, [["completed", "deleting", true]]);
  assert.equal(n.record(done).cleanupPhase, "deleted");
  assert.equal(n.record(done).cleanupAttempt, 1);
  assert.equal(n.record(done).cleanupAlreadyMissing, false);
  assert.equal(existsSync(n.zip(done)), false);
  assert.equal(n.record(rejected).cleanupPhase, null);
  assert.equal(existsSync(n.zip(rejected)), true);
  assert.equal(n.outputs("County").length, 2);
});

test("a failed deletion is tried again later by the feeder", async (t) => {
  const { cli, calls } = transformCli();
  let folder = "";
  const attempts: unknown[] = [];
  const n = await pinal(t, cli, {
    beforeRun: async (_service, _key, name) => {
      if (name === "delete-input")
        await chmod(folder, attempts.length < 2 ? 0o555 : 0o755);
    },
    afterRun: (_service, _key, name) => {
      if (name === "delete-input") {
        const { cleanupPhase, cleanupError, cleanupRetryAt } = n.record(id);
        attempts.push([cleanupPhase, !!cleanupError, !!cleanupRetryAt]);
      }
    },
  });
  const [id] = await n.seed(["P-1"]);
  folder = dirname(n.zip(id));

  await n.feed();

  assert.deepEqual(attempts, [
    ["deleting", true, true],
    ["deleting", true, true],
    ["deleted", false, false],
  ]);
  assert.equal(n.record(id).cleanupAttempt, 3);
  assert.equal(existsSync(n.zip(id)), false);
  assert.equal(calls.length, 3);
});

test("an input ZIP is only deleted by its owner, unread, unchanged and in its own place", async (t) => {
  const n = await pinal(t, transformCli().cli);
  const [id] = await n.seed(["P-1"]);
  const zip = n.zip(id);
  const attempt = async (now: number, verify = async () => {}) => {
    await deleteInputs(
      {
        db: n.db,
        job: jobHere(() => n.db),
        fips: n.plan.fips,
        artifacts: createArtifactStore({
          provider: "filesystem",
          root: n.root,
        }),
        verify,
      },
      [id, "s-unknown"],
      1000,
      () => now,
    );
    const { cleanupPhase, cleanupAttempt, cleanupError } = n.record(id);
    return [cleanupPhase, cleanupAttempt, cleanupError !== null];
  };
  const release = () => n.db.transaction((tx) => releaseInput(tx, id, 1));

  assert.equal(release(), false);
  assert.deepEqual(await attempt(1), [null, null, false]);
  const readers = n.db.select().from(steps).all();
  n.db.delete(steps).run();
  assert.equal(release(), false, "nothing proves that it was read");
  n.db.insert(steps).values(readers).run();

  n.db.update(steps).set({ status: "completed" }).run();
  assert.equal(release(), true);
  assert.deepEqual(await attempt(1, () => Promise.reject(Error("moved"))), [
    "deleting",
    null,
    false,
  ]);
  const { location } = n.record(id);
  n.db
    .update(records)
    .set({ location: location.replace(/s-./, "s-0") })
    .run();
  assert.deepEqual(await attempt(1), ["deleting", 1, true]);
  n.db.update(records).set({ location }).run();
  assert.deepEqual(await attempt(1000), ["deleting", 1, true], "too early");
  await writeFile(zip, "changed");
  assert.deepEqual(await attempt(1001), ["deleting", 2, true]);
  assert.match(n.record(id).cleanupError!, /mismatch/i);
  assert.equal(existsSync(zip), true);
  await rm(zip);
  assert.deepEqual(await attempt(9999), ["deleted", 3, false]);
  assert.equal(n.record(id).cleanupAlreadyMissing, true);
  assert.deepEqual(await attempt(9999), ["deleted", 3, false]);
});

test("the feeder waits until the county's old progress has been moved", async (t) => {
  const { cli, calls } = transformCli();
  const n = await pinal(t, cli);
  await n.seed(["P-1"]);
  n.db.update(county).set({ migratedAt: null }).run();

  await n.feed();
  assert.equal(calls.length, 0);

  n.db.update(county).set({ migratedAt: 1 }).run();
  await n.feed();
  assert.equal(calls.length, 3);
});

test("the feeder watches for new records for a minute, and runs queued behind it end at once", async (t) => {
  let checks = 0;
  let onCheck: (() => Promise<unknown>) | undefined;
  const { cli, calls } = transformCli();
  const n = await pinal(t, cli, {
    beforeRun: async (_service, _key, name) => {
      if (name !== "next-records" || ++checks !== 30) return;
      await onCheck?.();
      onCheck = undefined;
    },
  });

  onCheck = () => n.seed(["P-1"]);
  await n.feed();
  assert.equal(calls.length, 3);
  // 30 checks until the record came, then a minute without news.
  assert.ok(checks >= 90, "checked " + checks);

  checks = 0;
  for (let i = 0; i < 3; i++) await n.feed();
  assert.equal(checks, 3);

  await n.seed(["P-2"], { firstIndex: 2 });
  await n.feed();
  assert.equal(calls.length, 6);
});

test("a long queue is worked off in several feeder runs", async (t) => {
  const { cli, calls } = transformCli((_transform, _row, args) =>
    outcome(args, "skipped", "NO_QUALIFYING_SALE"),
  );
  const n = await pinal(t, cli);
  await n.seed(Array.from({ length: 520 }, (_, i) => "P-" + i));

  await n.feed();
  const first = calls.length;
  assert.ok(first >= 1500 && first < 1560, "ran " + first);
  assert.equal(n.h.sent.length, 1);
  // Legacy `run` hands its continuation over to `drain` so backlogs leave the old path immediately.
  assert.equal(n.h.sent[0].method, "drain");

  // Another sender's run in front of the continuation has nothing to add.
  await n.feed();
  assert.equal(calls.length, first);

  await drainAll(n.h);
  assert.equal(calls.length, 1560);
});

test("an outcome that does not add up is never trusted and counts as an unexplained failure", async (t) => {
  type Report = Record<string, unknown> & { script: Record<string, unknown> };
  const skipWith = (change: (report: Report) => void) => (args: string[]) => {
    const answer = structuredClone(
      outcome(args, "skipped", "NO_QUALIFYING_SALE"),
    ) as { ok: false; report: Report };
    change(answer.report);
    return answer;
  };
  const skipped = skipWith(() => {});
  const transforms: Record<string, (args: string[]) => unknown> = {
    "outcome with a successful exit": (args) => ({
      ok: true,
      report: skipped(args).report,
    }),
    "outcome next to an output": async (args) => {
      await writeFile(cliFlag(args, "--output-zip"), "unexpected");
      return skipped(args);
    },
    "output path that cannot be checked": async (args) => {
      const workDir = dirname(cliFlag(args, "--output-zip"));
      await rm(workDir, { recursive: true });
      await writeFile(workDir, "not a directory");
      return skipped(args);
    },
    "extra fields": skipWith((r) => Object.assign(r, { files: [] })),
    "another commit": skipWith((r) => (r.script.commit = "b".repeat(40))),
    "another input": skipWith((r) => (r.input_zip = "/wrong/input.zip")),
    "free text as reason": skipWith(
      (r) => (r.reason = "missing address for John Doe"),
    ),
    "another repository": skipWith((r) => (r.script.repository = "other/repo")),
    "no repository": skipWith((r) => delete r.script.repository),
    "another transform's script": skipWith(
      (r) => (r.script.path = "states/AZ/Pinal/transforms/other/handler.js"),
    ),
    "wrong county spelling in the path": skipWith(
      (r) => (r.script.path = "states/AZ/pinal/transforms/tax/handler.js"),
    ),
    "extra script field": skipWith((r) => (r.script.extra = "unexpected")),
    "outcome only quoted in an error": () =>
      crash('{"outcome":"skipped","reason":"NO_QUALIFYING_SALE"}'),
  };
  const validations: Record<string, object> = {
    "invalid without errors": { ...invalid, error_count: 0 },
    "invalid with a crash": { ...invalid, error: "schema load failed" },
    "invalid for another file": { ...invalid, input: "/wrong/output.zip" },
  };
  const { cli } = transformCli((transform, row, args) =>
    transform === "tax" ? (transforms[row]?.(args) as Answer) : undefined,
  );
  const n = await pinal(t, async (args, ...rest) => {
    if (args[0] === "validate") {
      const [, transform, row] = (await readFile(args[1], "utf8")).split(":");
      if (transform === "tax" && validations[row])
        return { ok: false, report: validations[row] };
    }
    return cli(args, ...rest);
  });
  const names = [...Object.keys(transforms), ...Object.keys(validations)];
  const ids = await n.seed(names);

  await n.feed();

  for (const [i, name] of names.entries()) {
    const tax = n.step(ids[i], "tax");
    assert.equal(tax.status, "rejected", name);
    assert.equal(tax.reason, "RETRY_EXHAUSTED", name);
    assert.equal(tax.unknownAttempts, 3, name);
    assert.doesNotMatch(tax.lastError!, /John Doe/, name);
    assert.equal(n.record(ids[i]).cleanupPhase, null, name);
  }
  assert.equal(n.outputs("Tax").length, 0);
});

test("a structured infrastructure error is retried without a limit, a lookalike is not", async (t) => {
  const errors: Record<string, () => Error> = {
    EAGAIN: () => Object.assign(Error("x"), { code: "EAGAIN" }),
    cause: () =>
      Error("cli could not run", {
        cause: Object.assign(Error("x"), { code: "ETIMEDOUT" }),
      }),
    throttled: () => Object.assign(Error("x"), { $retryable: {} }),
    "http 429": () =>
      Object.assign(Error("x"), { $metadata: { httpStatusCode: 429 } }),
    "only text": () => Error("EAGAIN ETIMEDOUT HTTP 429"),
    ENOENT: () => Object.assign(Error("x"), { code: "ENOENT" }),
  };
  const attempts = new Map<string, number>();
  const { cli } = transformCli((transform, row) => {
    if (transform !== "tax") return;
    const attempt = (attempts.get(row) ?? 0) + 1;
    attempts.set(row, attempt);
    if (attempt < 5) throw errors[row]();
  });
  const n = await pinal(t, cli);
  const names = Object.keys(errors);
  const ids = await n.seed(names);

  await n.feed();

  assert.deepEqual(
    names.map((name, i) => [name, n.step(ids[i], "tax").status]),
    [
      ["EAGAIN", "completed"],
      ["cause", "completed"],
      ["throttled", "completed"],
      ["http 429", "completed"],
      ["only text", "rejected"],
      ["ENOENT", "rejected"],
    ],
  );
});

test("transforms that the plan no longer has are left alone", async (t) => {
  const { cli, calls } = transformCli();
  const n = await pinal(t, cli);
  const [id] = await n.seed(["P-1"]);
  const plan = {
    ...n.plan,
    transforms: { county: n.plan.transforms.county },
    publications: { County: ["county"] },
  };

  await n.h.invoke("RecordFeeder", plan.fips, "run", { c: n.c, plan });

  assert.deepEqual(calls, ["county:P-1"]);
  assert.equal(n.step(id, "tax").status, "ready");
  assert.equal(n.record(id).cleanupPhase, null);
});

test("a new config version does not wait for the old version's long queue", async (t) => {
  const { cli } = transformCli((_transform, row, args) =>
    row.startsWith("old-")
      ? outcome(args, "skipped", "NO_QUALIFYING_SALE")
      : undefined,
  );
  const n = await pinal(t, cli);
  await n.seed(Array.from({ length: 520 }, (_, i) => "old-" + i));
  await n.feed();
  const plan = pinalPlan(COMMIT_B);
  const [id] = await seedRecords(n.root, n.db, plan, ["new"]);

  // This run is queued in front of the old version's continuation.
  await n.h.invoke("RecordFeeder", plan.fips, "run", { c: n.c, plan });
  await drainAll(n.h);

  assert.equal(n.step(id, "tax").status, "completed");
});

for (const state of ["began", "ended", "is being taken back"])
  test(`a configuration change that ${state} during a run keeps what is stored and does the rest once more under the new version`, async (t) => {
    const next = pinalPlan(COMMIT_B);
    let changed = false;
    const { cli, calls } = transformCli(async (_transform, row) => {
      if (row !== "P-9" || changed) return;
      changed = true;
      if (state === "ended") await adoptConfig(n.db, next, n.plan);
      else if (state === "began")
        n.db.update(county).set({ configCommit: COMMIT_B }).run();
      // The county is back on its old version, this record not yet.
      else
        for (const table of [records, steps])
          n.db
            .update(table)
            .set({ configCommit: COMMIT_B })
            .where(eq(table.archiveId, ids[9]))
            .run();
    });
    const n = await pinal(t, cli);
    let ids: string[] = [];
    // More than the feeder has running at once: some are done, some not begun.
    ids = await n.seed(Array.from({ length: 20 }, (_, i) => "P-" + i));

    await n.feed();
    await adoptConfig(n.db, next, n.plan);

    const finished = n.outputs("Tax").map((o) => o.lineage.inputArchiveId);
    assert.ok(finished.length > 0 && finished.length < 20);
    assert.ok(!finished.includes(ids[9]));
    for (const id of ids) {
      const status = finished.includes(id) ? "completed" : "ready";
      for (const transform of ["county", "tax", "sales_history"]) {
        assert.equal(n.step(id, transform).status, status);
        assert.equal(n.step(id, transform).configCommit, COMMIT_B);
      }
    }
    calls.length = 0;

    await n.h.invoke("RecordFeeder", next.fips, "run", { c: n.c, plan: next });

    assert.equal(calls.length, 3 * (20 - finished.length));
    for (const group of ["County", "Tax", "Sales History"]) {
      const outputs = n.outputs(group);
      assert.deepEqual(
        outputs.map((o) => [o.listedUnder, o.position]),
        ids.map((_, i) => [COMMIT_B, i]),
      );
      assert.deepEqual(
        outputs.map((o) => o.lineage.inputArchiveId).sort(),
        [...ids].sort(),
      );
      // Each one still tells which version made it.
      for (const o of outputs)
        assert.equal(
          o.configCommit,
          finished.includes(o.lineage.inputArchiveId) ? COMMIT_A : COMMIT_B,
        );
    }
    assert.equal(
      n.db.$count(records, eq(records.cleanupPhase, "deleted")).sync(),
      20,
    );
  });

test("what ran while the scripts changed is done again with the new ones, without moving a row", async (t) => {
  let next: CountyPlan | undefined;
  const { cli, calls } = transformCli(async (_transform, row) => {
    if (row !== "P-9" || next) return;
    next = pinalPlan(COMMIT_B);
    next = await switchPlan(n.db, next, n.plan);
  });
  const n = await pinal(t, cli);
  await adoptConfig(n.db, n.plan);
  const ids = await n.seed(Array.from({ length: 20 }, (_, i) => "P-" + i));

  await n.feed();

  const finished = n.outputs("Tax").map((o) => o.lineage.inputArchiveId);
  assert.ok(finished.length > 0 && finished.length < 20);
  calls.length = 0;
  await n.h.invoke("RecordFeeder", n.plan.fips, "run", { c: n.c, plan: next! });

  assert.equal(calls.length, 3 * (20 - finished.length));
  const outputs = n.outputs("Tax");
  assert.deepEqual(
    outputs.map((o) => [o.listedUnder, o.position]),
    ids.map((_, i) => [COMMIT_A, i]),
  );
  for (const { lineage, ...output } of outputs) {
    const isOld = finished.includes(lineage.inputArchiveId);
    const { status, configCommit, madeCommit } = n.step(
      lineage.inputArchiveId,
      "tax",
    );
    assert.equal(output.configCommit, isOld ? COMMIT_A : COMMIT_B);
    assert.ok(output.location.includes(output.configCommit));
    assert.deepEqual(
      [status, configCommit, madeCommit],
      ["completed", COMMIT_A, isOld ? null : COMMIT_B],
    );
  }
});

test("a ZIP marked for deletion before a configuration change is deleted, so a new transform can fetch it again", async (t) => {
  let folder = "";
  const n = await pinal(t, transformCli().cli, {
    beforeRun: async (_service, _key, name) => {
      if (name === "delete-input" && folder) await chmod(folder, 0o555);
    },
    // The county adopts another version before the deletion is tried again.
    afterRun: async (_service, _key, name) => {
      if (name !== "delete-input" || !folder) return;
      await chmod(folder, 0o755);
      folder = "";
      await adoptConfig(n.db, next, n.plan);
    },
  });
  const plan = pinalPlan(COMMIT_B);
  const next = {
    ...plan,
    transforms: { ...plan.transforms, owners: { dataset: "parcel_detail" } },
    publications: { ...plan.publications, County: ["county", "owners"] },
  };
  const [id] = await n.seed(["P-1"]);
  folder = dirname(n.zip(id));
  await n.feed();
  assert.equal(n.record(id).cleanupPhase, "deleting");
  assert.equal(n.step(id, "owners").status, "pending");

  n.db.update(records).set({ cleanupRetryAt: null }).run();
  await n.h.invoke("RecordFeeder", next.fips, "run", { c: n.c, plan: next });

  assert.equal(n.record(id).cleanupPhase, "deleted");
  assert.equal(existsSync(n.zip(id)), false);
  assert.equal(n.db.select().from(requests).get()?.archiveId, id);
});

test("a record's steps are found by the record, not among all of its version", async (t) => {
  const root = await tmpRoot(t, "record-steps-");
  const plan = pinalPlan(COMMIT_A);
  const db = openMigratedCounty(t, root, plan);
  const prepare = t.mock.method(db.$client, "prepare");
  nextRecords(db, plan, 1, 1);
  const preparedSql = prepare.mock.calls.map((call) =>
    String(call.arguments[0]),
  );
  const lookupSql = preparedSql.find(
    (text) =>
      text.includes('from "steps"') &&
      text.includes('"steps"."archive_id" = ?') &&
      text.includes('+"steps"."config_commit" = ?'),
  );
  assert.ok(lookupSql, "expected prepared runnable-steps query");
  const lookups = db.$client
    .prepare("EXPLAIN QUERY PLAN " + lookupSql)
    .all("s-1", COMMIT_A, 1)
    .map((row) => String(row.detail));
  assert.deepEqual(lookups, [
    "SEARCH steps USING INDEX sqlite_autoindex_steps_1 (archive_id=?)",
  ]);

  // New records are found without reading the old rejects.
  const query = preparedSql.find((text) => text.includes("reprocessed_at"));
  const plans = db.$client.prepare("EXPLAIN QUERY PLAN " + query).all();
  assert.match(String(plans[0].detail), /^SEARCH steps USING INDEX steps_new /);
  assert.ok(!plans.some((row) => String(row.detail).includes("TEMP B-TREE")));
});

test("createTransformLimiter caps concurrency in FIFO order, releases on failure, and wakes waiters when raised or uncapped", async () => {
  const limiter = createTransformLimiter(2);
  let active = 0;
  let maxActive = 0;
  const started: number[] = [];
  const gates = Array.from({ length: 5 }, () => Promise.withResolvers<void>());

  const tasks = gates.map((gate, i) =>
    limiter.run(async () => {
      started.push(i);
      active++;
      maxActive = Math.max(maxActive, active);
      try {
        await gate.promise;
        if (i === 1) throw Error("boom");
        return i;
      } finally {
        active--;
      }
    }),
  );

  await Promise.resolve();
  assert.deepEqual(started, [0, 1]);
  assert.equal(active, 2);

  // Failure releases slot to the next FIFO waiter.
  gates[1].resolve();
  await assert.rejects(tasks[1], /boom/);
  await Promise.resolve();
  assert.deepEqual(started, [0, 1, 2]);
  assert.equal(maxActive, 2);

  // Clearing the cap immediately wakes all remaining queued waiters.
  limiter.setLimit(null);
  await Promise.resolve();
  assert.deepEqual(started, [0, 1, 2, 3, 4]);
  assert.equal(active, 4);

  for (const i of [0, 2, 3, 4]) gates[i].resolve();
  assert.deepEqual(
    await Promise.all([tasks[0], tasks[2], tasks[3], tasks[4]]),
    [0, 2, 3, 4],
  );
});

test("RecordWorkflow enforces node-wide transformConcurrency cap, honors false opt-out, and commits outputs via consuming hard link", async (t) => {
  // 1. Cap = 2 across 3 records x 3 transforms (= 9 parallel transforms).
  let active = 0;
  let maxActive = 0;
  const outputInodes = new Map<string, bigint>();
  const { cli: baseCli } = transformCli();
  const measuredCli: Cli = async (args, timeoutMs, env) => {
    if (args[0] !== "transform") return baseCli(args, timeoutMs, env);
    active++;
    maxActive = Math.max(maxActive, active);
    try {
      await new Promise((r) => setTimeout(r, 15));
      const res = await baseCli(args, timeoutMs, env);
      const outPath = cliFlag(args, "--output-zip");
      const transform = cliFlag(args, "--transform");
      const row = await readFile(cliFlag(args, "--input-zip"), "utf8");
      outputInodes.set(
        `${transform}:${row}`,
        (await lstat(outPath, { bigint: true })).ino,
      );
      return res;
    } finally {
      active--;
    }
  };

  const cappedNode = await pinal(t, measuredCli, undefined, {
    transformConcurrency: 2,
  });
  await cappedNode.seed(["P-1", "P-2", "P-3"]);
  await cappedNode.feed();

  assert.equal(maxActive, 2);
  assert.equal(outputInodes.size, 9);
  for (const group of ["County", "Tax", "Sales History"]) {
    const outs = cappedNode.outputs(group);
    assert.equal(outs.length, 3);
    for (const out of outs) {
      const storedIno = (
        await lstat(join(cappedNode.root, out.location), { bigint: true })
      ).ino;
      const row = out.lineage.recordKey;
      // RecordWorkflow calls putTransformOutput(..., { consume: true }),
      // reusing the staged output.zip inode on the same filesystem.
      const matchingIno = [...outputInodes.entries()].find(
        ([k]) =>
          k.startsWith(`${out.transformId}:`) &&
          storedIno === outputInodes.get(k),
      );
      assert.ok(
        matchingIno,
        `expected stored output ${out.location} (${row}) to reuse staged inode`,
      );
    }
  }

  // 2. Opt-out (`transformConcurrency: false`) runs uncapped across all 9 transforms.
  let uncappedActive = 0;
  let uncappedMax = 0;
  const { cli: baseUncappedCli } = transformCli();
  const uncappedCli: Cli = async (args, timeoutMs, env) => {
    if (args[0] !== "transform") return baseUncappedCli(args, timeoutMs, env);
    uncappedActive++;
    uncappedMax = Math.max(uncappedMax, uncappedActive);
    try {
      await new Promise((r) => setTimeout(r, 25));
      return await baseUncappedCli(args, timeoutMs, env);
    } finally {
      uncappedActive--;
    }
  };
  const uncappedNode = await pinal(t, uncappedCli, undefined, {
    transformConcurrency: false,
  });
  await uncappedNode.seed(["P-1", "P-2", "P-3"]);
  await uncappedNode.feed();
  assert.ok(
    uncappedMax > 2,
    `expected uncapped concurrency > 2, got ${uncappedMax}`,
  );
});

test("RecordFeeder/drain processes records inline without invoking RecordWorkflow, deletes inputs, and retries transient/CliTransportError failures without burning unknownAttempts", async (t) => {
  let workflowCalls = 0;
  let taxAttempts = 0;
  const { cli, calls } = transformCli((transform, row, args) => {
    if (transform === "tax" && row === "P-2" && taxAttempts++ < 4) {
      if (taxAttempts <= 2) throw new CliTransportError("serve worker crashed");
      return outcome(args, "retryable", "TEMPORARY_UNAVAILABLE");
    }
    if (transform === "sales_history" && row === "P-3")
      return outcome(args, "skipped", "NO_QUALIFYING_SALE");
  });
  const n = await pinal(t, cli, {
    beforeInvoke: (service) => {
      if (service === "RecordWorkflow") workflowCalls++;
    },
  });
  const ids = await n.seed(["P-1", "P-2", "P-3"]);

  await n.h.invoke("RecordFeeder", n.plan.fips, "drain", {
    c: n.c,
    plan: n.plan,
  });

  assert.equal(workflowCalls, 0, "drain must not spawn RecordWorkflow runs");
  assert.equal(calls.filter((c) => c === "tax:P-2").length, 5);
  assert.equal(n.outputs("County").length, 3);
  assert.equal(n.outputs("Tax").length, 3);
  assert.equal(n.outputs("Sales History").length, 2);
  const tax2 = n.step(ids[1], "tax");
  assert.equal(tax2.status, "completed");
  assert.equal(tax2.attempts, 5);
  assert.equal(tax2.unknownAttempts, null);
  assert.equal(n.step(ids[2], "sales_history").status, "skipped");
  for (const id of ids) {
    assert.equal(n.record(id).cleanupPhase, "deleted");
    assert.equal(existsSync(n.zip(id)), false);
  }
});

test("RecordFeeder/drain syncs the database once per wave, after storing results and before deleting any input", async (t) => {
  const { cli } = transformCli((transform, row, args) =>
    transform === "tax" && row === "kept"
      ? outcome(args, "rejected", "NO_HOUSE_NUMBER")
      : undefined,
  );
  const n = await pinal(t, cli);
  const seen: unknown[] = [];
  let ids: string[] = [];
  watchSyncs(t, () => seen.push(ids.map(n.releaseState)));

  const [kept] = await n.seed(["kept"]);
  await n.drain();
  assert.equal(n.step(kept, "tax").status, "rejected");
  assert.deepEqual(seen, [], "nothing to delete needs no sync");

  ids = await n.seed(
    Array.from({ length: DRAIN_CONCURRENCY + 4 }, (_, i) => "P-" + i),
    { firstIndex: 2 },
  );
  await n.drain();
  assert.deepEqual(seen, [ids.map(() => ["completed", "deleting", true])]);
  for (const id of ids) {
    assert.equal(n.record(id).cleanupPhase, "deleted");
    assert.equal(n.record(id).runs, 1);
    assert.equal(existsSync(n.zip(id)), false);
  }
  assert.equal(existsSync(n.zip(kept)), true);
});

test("recordConcurrency sets how many records of a county are in work", async (t) => {
  for (const [recordConcurrency, expected] of [
    [undefined, DRAIN_CONCURRENCY],
    [40, 40],
  ]) {
    const rows = new Set<string>();
    const all = Promise.withResolvers<void>();
    const { cli } = transformCli(async (_transform, row) => {
      rows.add(row);
      if (rows.size === expected) all.resolve();
      await all.promise;
      // Time for one too many to show up.
      if (rows.size === expected) await new Promise((r) => setTimeout(r, 200));
      most ||= rows.size;
    });
    let most = 0;
    const n = await pinal(
      t,
      cli,
      undefined,
      { transformConcurrency: false },
      undefined,
      { recordConcurrency },
    );
    // Running work is compared with the stored county, so no default may show.
    assert.equal(n.c.recordConcurrency, recordConcurrency);
    await n.seed(Array.from({ length: 50 }, (_, i) => "P-" + i));
    await n.drain();
    assert.equal(most, expected);
    assert.equal(n.outputs("Tax").length, 50);
  }
});

test("RecordFeeder/drain deletes ZIPs while a long wave goes on, each only after a sync that follows its stored results", async (t) => {
  const total = 2 * DRAIN_WAVE_RECORDS + 20;
  const durable = new Set<string>();
  let ids: string[] = [];
  let completed: string[] = [];
  const gone = () => ids.filter((id) => !existsSync(n.zip(id)));
  let goneMidWave = 0;
  const { cli } = transformCli(async (_transform, row) => {
    if (row !== "P-" + (total - 1)) return;
    // The last record ends the wave, so what goes before it does went mid-wave.
    for (let i = 0; i < 1000 && !gone().length; i++)
      await new Promise((r) => setTimeout(r, 10));
    goneMidWave = gone().length;
  });
  const n = await pinal(t, cli, undefined, undefined, undefined, {
    recordConcurrency: 64,
  });
  ids = await n.seed(Array.from({ length: total }, (_, i) => "P-" + i));
  let syncs = 0;
  watchSyncs(
    t,
    () => {
      for (const id of completed) durable.add(id);
      syncs++;
    },
    () => {
      for (const id of gone()) assert.ok(durable.has(id), id);
      completed = ids.filter((id) =>
        ["county", "tax", "sales_history"].every(
          (transform) => n.step(id, transform).status === "completed",
        ),
      );
    },
  );

  await n.drain();

  assert.equal(n.outputs("Tax").length, total, "all in one wave");
  assert.ok(goneMidWave > 0);
  assert.ok(syncs >= 2);
  for (const id of gone()) assert.ok(durable.has(id), id);
  assert.equal(gone().length, total);
});

test("RecordFeeder/drain finishes deletions whose results were lost, and leaves their queries to the county's thread", async (t) => {
  if (!threadsMayWrite()) return t.skip("no thread may write");
  const n = await pinal(t, transformCli().cli);
  const ids = await n.seed(
    Array.from({ length: DRAIN_CONCURRENCY + 4 }, (_, i) => "P-" + i),
  );
  const cleanups = () => ids.map((id) => n.record(id).cleanupPhase);
  const { postMessage } = Worker.prototype;
  const post = t.mock.method(
    Worker.prototype,
    "postMessage",
    function (this: Worker, message: { name?: string }) {
      if (message.name === "saveDeletions") return void this.terminate();
      return postMessage.call(this, message);
    },
  );
  let onMain = 0;
  const { prepare } = DatabaseSync.prototype;
  const prepared = t.mock.method(
    DatabaseSync.prototype,
    "prepare",
    function (this: DatabaseSync, query: string) {
      if (query.includes("cleanup_phase")) onMain++;
      return prepare.call(this, query);
    },
  );

  await assert.rejects(n.drain, /database thread stopped/);
  prepared.mock.restore();
  assert.equal(onMain, 0);
  assert.ok(ids.every((id) => !existsSync(n.zip(id))));
  assert.deepEqual(new Set(cleanups()), new Set(["deleting"]));

  post.mock.restore();
  await n.drain();
  assert.deepEqual(new Set(cleanups()), new Set(["deleted"]));
  assert.ok(ids.every((id) => n.record(id).cleanupAlreadyMissing));
});

test("RecordFeeder/drain pauses a blocked transform immediately mid-wave while completing siblings", async (t) => {
  const { cli, calls } = transformCli((transform, _row, args) =>
    transform === "tax"
      ? outcome(args, "blocked", "INCOMPATIBLE_HANDLER")
      : undefined,
  );
  const n = await pinal(t, cli);
  const ids = await n.seed(
    Array.from({ length: DRAIN_CONCURRENCY + 12 }, (_, i) => "P-" + i),
  );

  await n.h.invoke("RecordFeeder", n.plan.fips, "drain", {
    c: n.c,
    plan: n.plan,
  });

  assert.equal(n.outputs("County").length, ids.length);
  assert.equal(n.outputs("Sales History").length, ids.length);
  const statuses = ids.map((id) => n.step(id, "tax").status);
  assert.equal(statuses.filter((s) => s === "blocked").length, 1);
  assert.equal(statuses.filter((s) => s === "ready").length, ids.length - 1);
  assert.ok(
    calls.filter((c) => c.startsWith("tax:")).length <= DRAIN_CONCURRENCY,
  );
});

test("RecordFeeder/drain continues large backlogs in waves, adopts newer config, and suppresses redundant wakes", async (t) => {
  const { cli } = transformCli();
  const n = await pinal(t, cli);
  const total = DRAIN_WAVE_RECORDS + 15;
  await n.seed(Array.from({ length: total }, (_, i) => "P-" + i));

  await n.h.invoke("RecordFeeder", n.plan.fips, "drain", {
    c: n.c,
    plan: n.plan,
  });

  // First wave processed DRAIN_WAVE_RECORDS and scheduled a resumed continuation.
  assert.equal(n.outputs("County").length, DRAIN_WAVE_RECORDS);
  const resumed = n.h.sent.filter(
    (m) => m.to === "RecordFeeder" && m.method === "drain",
  );
  assert.equal(resumed.length, 1);
  assert.deepEqual(resumed[0].input, { c: n.c, plan: n.plan, resumed: true });

  // A redundant non-resumed wake within IDLE_MS is a fast no-op.
  await n.h.invoke("RecordFeeder", n.plan.fips, "drain", {
    c: n.c,
    plan: n.plan,
  });
  assert.equal(n.outputs("County").length, DRAIN_WAVE_RECORDS);

  // Draining the resumed continuation finishes the remaining 15 records.
  await drainAll(n.h);
  assert.equal(n.outputs("County").length, total);
  assert.equal(n.outputs("Tax").length, total);
  assert.equal(n.outputs("Sales History").length, total);
});

test("RecordFeeder/drain stops cleanly on config change and ownership loss mid-wave", async (t) => {
  // 1. Config change mid-wave
  const next = pinalPlan(COMMIT_B);
  let switched = false;
  const { cli } = transformCli(async (_transform, row) => {
    if (row !== "P-0" || switched) return;
    switched = true;
    await adoptConfig(n.db, next, n.plan);
  });
  const n = await pinal(t, cli);
  const ids = await n.seed(
    Array.from({ length: DRAIN_CONCURRENCY + 8 }, (_, i) => "P-" + i),
  );

  await n.h.invoke("RecordFeeder", n.plan.fips, "drain", {
    c: n.c,
    plan: n.plan,
  });
  assert.equal(
    n.h.sent.filter((m) => m.to === "RecordFeeder").length,
    0,
    "config change must not self-resume old plan",
  );
  await n.h.invoke("RecordFeeder", next.fips, "drain", { c: n.c, plan: next });
  assert.equal(n.outputs("County").length, ids.length);

  // 2. Ownership loss mid-wave
  let revoked = false;
  const n2 = await pinal(
    t,
    transformCli(async (_transform, row) => {
      if (row === "P-0" && !revoked) {
        revoked = true;
        await writeOwner(n2.ownerFile, "other-node", n2.c.generation);
      }
    }).cli,
  );
  await n2.seed(
    Array.from({ length: DRAIN_CONCURRENCY + 8 }, (_, i) => "P-" + i),
  );
  await n2.h.invoke("RecordFeeder", n2.plan.fips, "drain", {
    c: n2.c,
    plan: n2.plan,
  });
  assert.ok(n2.outputs("County").length < DRAIN_CONCURRENCY + 8);
  assert.equal(n2.h.sent.filter((m) => m.to === "RecordFeeder").length, 0);
});

test("RecordFeeder/drain is idempotent across crash-replay (repeatRun)", async (t) => {
  const { cli } = transformCli();
  const n = await pinal(t, cli, {
    repeatRun: (_service, name) => name === "drain-wave",
  });
  const ids = await n.seed(["P-1", "P-2", "P-3", "P-4"]);

  await n.h.invoke("RecordFeeder", n.plan.fips, "drain", {
    c: n.c,
    plan: n.plan,
  });

  for (const group of ["County", "Tax", "Sales History"]) {
    assert.deepEqual(
      n.outputs(group).map((o) => o.position),
      [0, 1, 2, 3],
    );
  }
  for (const id of ids) {
    assert.equal(n.record(id).cleanupPhase, "deleted");
    assert.equal(n.record(id).runs, 1);
  }
});

test("RecordFeeder/drain enforces transformConcurrency on CLI calls while letting FS work overlap", async (t) => {
  let activeCli = 0;
  let maxActiveCli = 0;
  const { cli: baseCli } = transformCli();
  const measuredCli: Cli = async (args, timeoutMs, env) => {
    if (args[0] !== "transform" && args[0] !== "validate")
      return baseCli(args, timeoutMs, env);
    activeCli++;
    maxActiveCli = Math.max(maxActiveCli, activeCli);
    try {
      await new Promise((r) => setTimeout(r, 15));
      return await baseCli(args, timeoutMs, env);
    } finally {
      activeCli--;
    }
  };
  const n = await pinal(t, measuredCli, undefined, { transformConcurrency: 2 });
  await n.seed(["P-1", "P-2", "P-3", "P-4"]);

  await n.h.invoke("RecordFeeder", n.plan.fips, "drain", {
    c: n.c,
    plan: n.plan,
  });

  assert.equal(maxActiveCli, 2);
  assert.equal(n.outputs("County").length, 4);
  assert.equal(n.outputs("Tax").length, 4);
  assert.equal(n.outputs("Sales History").length, 4);
});

test("RecordFeeder/drain resumes when hitting MAX_DRAIN_TURNS on trickling work", async (t) => {
  let turn = 0;
  const { cli } = transformCli();
  const n = await pinal(t, cli, {
    beforeRun: async (_service, _key, name) => {
      if (name !== "drain-wave") return;
      turn++;
      // Seed 1 record every 20 turns so idleUntil keeps sliding past MAX_DRAIN_TURNS (100)
      // without reaching DRAIN_WAVE_RECORDS (200).
      if (turn <= 100 && turn % 20 === 0)
        await n.seed([`trickle-${turn}`], { firstIndex: turn });
    },
  });
  await n.seed(["trickle-0"], { firstIndex: 1 });

  await n.h.invoke("RecordFeeder", n.plan.fips, "drain", {
    c: n.c,
    plan: n.plan,
  });

  assert.equal(turn, 100);
  assert.equal(n.outputs("County").length, 6);
  const resumed = n.h.sent.filter(
    (m) => m.to === "RecordFeeder" && m.method === "drain",
  );
  assert.equal(resumed.length, 1);
  assert.deepEqual(resumed[0].input, { c: n.c, plan: n.plan, resumed: true });
});

test("RecordFeeder/drain polls and picks up newly arriving records while earlier records remain in flight", async (t) => {
  const hold = Promise.withResolvers<void>();
  const p1Started = Promise.withResolvers<void>();
  const p2Done = Promise.withResolvers<void>();
  let p2Count = 0;
  const { cli } = transformCli(async (_transform, row) => {
    if (row === "P-1") {
      p1Started.resolve();
      await hold.promise;
    } else if (row === "P-2" && ++p2Count === 3) {
      p2Done.resolve();
    }
  });
  const n = await pinal(t, cli);
  await n.seed(["P-1"], { firstIndex: 1 });

  const draining = n.h.invoke("RecordFeeder", n.plan.fips, "drain", {
    c: n.c,
    plan: n.plan,
  });
  await p1Started.promise;
  // Seed P-2 while P-1 is held in flight with free concurrency slots.
  await n.seed(["P-2"], { firstIndex: 2 });
  await p2Done.promise;
  assert.equal(n.outputs("County").length <= 1, true);
  hold.resolve();
  await draining;
  assert.equal(n.outputs("County").length, 2);
  assert.equal(n.outputs("Tax").length, 2);
  assert.equal(n.outputs("Sales History").length, 2);
});

test("RecordFeeder/drain routes OCR transforms (including group-only matches) through ocrTransformConcurrency with serve disabled, keeps >DRAIN_WAVE_RECORDS fast transforms moving while OCR is held, and honors false opt-out", async (t) => {
  const mixedPlan = {
    ...pinalPlan(COMMIT_A),
    dataGroups: ["County", "Tax", "Mortgage"],
    transforms: {
      county: { dataset: "parcel_detail" },
      tax: { dataset: "parcel_detail" },
      loans: { dataset: "parcel_detail" },
    },
    publications: {
      County: ["county"],
      Tax: ["tax"],
      Mortgage: ["loans"],
    },
  };
  const mixedCfg = (root: string) => ({
    ...pinalConfig(join(root, "unused.csv")),
    dataGroups: ["County", "Tax", "Mortgage"],
    retryMs: 1000,
  });
  const groupFor = (transform: string) =>
    transform === "county"
      ? "County"
      : transform === "tax"
        ? "Tax"
        : "Mortgage";

  function makeMixedCli(opts: {
    onTransform: (transform: string, env?: NodeJS.ProcessEnv) => Promise<void>;
    onValidate?: (env?: NodeJS.ProcessEnv) => void;
    onTransformDone?: (transform: string) => void;
  }): Cli {
    return async (args, _timeoutMs, env) => {
      if (args[0] === "validate") {
        opts.onValidate?.(env);
        return validateOk();
      }
      const transform = cliFlag(args, "--transform");
      const row = await readFile(cliFlag(args, "--input-zip"), "utf8");
      try {
        await opts.onTransform(transform, env);
        await writeFile(
          cliFlag(args, "--output-zip"),
          `out:${transform}:${row}`,
        );
        return fakeTransformReport({
          transform,
          dataset: "parcel_detail",
          dataGroup: groupFor(transform),
          state: mixedPlan.state,
          county: mixedPlan.scriptCounty,
          commit: COMMIT_A,
        });
      } finally {
        opts.onTransformDone?.(transform);
      }
    };
  }

  // 1. > DRAIN_WAVE_RECORDS (205) mixed records with ocrTransformConcurrency=1
  //    and transformConcurrency=4: hold the first group-only Mortgage OCR
  //    transform and verify ALL 410 fast transforms across all 205 records
  //    finish while OCR is held, and OCR sets ELEPHANT_CLI_SERVE=0 while
  //    validate and fast transforms do not.
  const totalRecords = DRAIN_WAVE_RECORDS + 5;
  const ocrStarted = Promise.withResolvers<void>();
  const releaseOcr = Promise.withResolvers<void>();
  const fastDone = Promise.withResolvers<void>();
  let activeOcr = 0;
  let maxOcr = 0;
  let activeFast = 0;
  let maxFast = 0;
  let fastCompleted = 0;
  let heldFirstOcr = false;
  const serveEnvs: { kind: string; serve: string | undefined }[] = [];

  const mixedCli = makeMixedCli({
    onValidate: (env) => {
      serveEnvs.push({ kind: "validate", serve: env?.ELEPHANT_CLI_SERVE });
    },
    onTransform: async (transform, env) => {
      const isOcr = transform === "loans";
      serveEnvs.push({
        kind: isOcr ? "ocr" : "fast",
        serve: env?.ELEPHANT_CLI_SERVE,
      });
      if (isOcr) {
        activeOcr++;
        maxOcr = Math.max(maxOcr, activeOcr);
        if (!heldFirstOcr) {
          heldFirstOcr = true;
          ocrStarted.resolve();
          await releaseOcr.promise;
        }
      } else {
        activeFast++;
        maxFast = Math.max(maxFast, activeFast);
        await new Promise((r) => setImmediate(r));
      }
    },
    onTransformDone: (transform) => {
      if (transform === "loans") activeOcr--;
      else {
        activeFast--;
        if (++fastCompleted === totalRecords * 2) fastDone.resolve();
      }
    },
  });

  const root = await tmpRoot(t, "ocr-split-");
  const { c, h } = await setupSharedNode(
    root,
    "pinal",
    mixedCfg(root),
    mixedCli,
    undefined,
    undefined,
    undefined,
    undefined,
    { transformConcurrency: 4, ocrTransformConcurrency: 1 },
  );
  const db = openMigratedCounty(t, root, mixedPlan);
  const rows = countyRows(db);
  await seedRecords(
    root,
    db,
    mixedPlan,
    Array.from({ length: totalRecords }, (_, i) => `P-${i + 1}`),
  );

  const draining = h.invoke("RecordFeeder", mixedPlan.fips, "drain", {
    c,
    plan: mixedPlan,
  });
  await ocrStarted.promise;
  await fastDone.promise;
  assert.equal(maxOcr, 1);
  assert.equal(maxFast, 4);
  releaseOcr.resolve();
  await draining;
  await drainAll(h);

  assert.equal(maxOcr, 1);
  assert.equal(maxFast, 4);
  assert.equal(rows.outputs("County").length, totalRecords);
  assert.equal(rows.outputs("Tax").length, totalRecords);
  assert.equal(rows.outputs("Mortgage").length, totalRecords);
  assert.ok(
    serveEnvs.filter((e) => e.kind === "ocr").every((e) => e.serve === "0"),
    "every OCR transform (including group-only) must disable serve",
  );
  assert.ok(
    serveEnvs
      .filter((e) => e.kind !== "ocr")
      .every((e) => e.serve === undefined),
    "fast transforms and validate must remain eligible for compute serve",
  );

  // 2. Opt-out (`ocrTransformConcurrency: false`) runs OCR transforms uncapped.
  let uncappedOcr = 0;
  let maxUncappedOcr = 0;
  const uncappedCli = makeMixedCli({
    onTransform: async (transform) => {
      if (transform === "loans") {
        uncappedOcr++;
        maxUncappedOcr = Math.max(maxUncappedOcr, uncappedOcr);
      }
      await new Promise((r) => setTimeout(r, 25));
    },
    onTransformDone: (transform) => {
      if (transform === "loans") uncappedOcr--;
    },
  });

  const root2 = await tmpRoot(t, "ocr-uncapped-");
  const { c: c2, h: h2 } = await setupSharedNode(
    root2,
    "pinal",
    mixedCfg(root2),
    uncappedCli,
    undefined,
    undefined,
    undefined,
    undefined,
    { transformConcurrency: 1, ocrTransformConcurrency: false },
  );
  const db2 = openMigratedCounty(t, root2, mixedPlan);
  await seedRecords(root2, db2, mixedPlan, ["P-1", "P-2", "P-3"]);
  await h2.invoke("RecordFeeder", mixedPlan.fips, "drain", {
    c: c2,
    plan: mixedPlan,
  });
  assert.ok(
    maxUncappedOcr > 1,
    `expected uncapped OCR concurrency > 1 even with transformConcurrency=1, got ${maxUncappedOcr}`,
  );

  // 3. Separate fast-only dataset (> DRAIN_WAVE_RECORDS records releasing inputs)
  //    continues draining and deleting inputs without stalling while OCR dataset is held.
  const separatePlan = {
    ...pinalPlan(COMMIT_A),
    dataGroups: ["County", "Mortgage"],
    sources: {
      assessor: { mode: "direct" as const, host: "assessor.pinal.example.org" },
      clerk: { mode: "direct" as const, host: "clerk.pinal.example.org" },
    },
    datasets: {
      parcel_detail: { sources: ["assessor"] },
      mortgage_docs: { sources: ["clerk"] },
    },
    transforms: {
      county: { dataset: "parcel_detail" },
      mortgage: { dataset: "mortgage_docs" },
    },
    publications: {
      County: ["county"],
      Mortgage: ["mortgage"],
    },
  };
  const separateFastTotal = DRAIN_WAVE_RECORDS + 5;
  const sepOcrStarted = Promise.withResolvers<void>();
  const sepReleaseOcr = Promise.withResolvers<void>();
  const sepFastDone = Promise.withResolvers<void>();
  let sepFastCount = 0;
  const sepCli: Cli = async (args) => {
    if (args[0] === "validate") return validateOk();
    const transform = cliFlag(args, "--transform");
    const row = await readFile(cliFlag(args, "--input-zip"), "utf8");
    if (transform === "mortgage") {
      sepOcrStarted.resolve();
      await sepReleaseOcr.promise;
    } else {
      await new Promise((r) => setImmediate(r));
    }
    await writeFile(cliFlag(args, "--output-zip"), `out:${transform}:${row}`);
    if (transform === "county" && ++sepFastCount === separateFastTotal)
      sepFastDone.resolve();
    return fakeTransformReport({
      transform,
      dataset: transform === "county" ? "parcel_detail" : "mortgage_docs",
      dataGroup: transform === "county" ? "County" : "Mortgage",
      state: separatePlan.state,
      county: separatePlan.scriptCounty,
      commit: COMMIT_A,
    });
  };
  const root3 = await tmpRoot(t, "ocr-separate-ds-");
  const { c: c3, h: h3 } = await setupSharedNode(
    root3,
    "pinal",
    {
      state: "AZ",
      hosts: ["assessor.pinal.example.org", "clerk.pinal.example.org"],
      dataGroups: ["County", "Mortgage"],
      sources: {
        assessor: { list: join(root3, "a.csv") },
        clerk: { list: join(root3, "c.csv") },
      },
      retryMs: 1000,
    },
    sepCli,
    undefined,
    undefined,
    undefined,
    undefined,
    { transformConcurrency: 4, ocrTransformConcurrency: 1 },
  );
  const db3 = openMigratedCounty(t, root3, separatePlan);
  const rows3 = countyRows(db3);
  await seedRecords(root3, db3, separatePlan, ["M-1"], { sourceId: "clerk" });
  const fastIds = await seedRecords(
    root3,
    db3,
    separatePlan,
    Array.from({ length: separateFastTotal }, (_, i) => `F-${i + 1}`),
    { sourceId: "assessor" },
  );
  const sepDrain = h3.invoke("RecordFeeder", separatePlan.fips, "drain", {
    c: c3,
    plan: separatePlan,
  });
  await sepOcrStarted.promise;
  await sepFastDone.promise;
  sepReleaseOcr.resolve();
  await sepDrain;
  await drainAll(h3);
  assert.equal(rows3.outputs("County").length, separateFastTotal);
  assert.equal(rows3.outputs("Mortgage").length, 1);
  assert.ok(
    fastIds.every((id) => rows3.record(id).cleanupPhase === "deleted"),
    "all fast-only inputs deleted across flushed batches",
  );
});

test("transformRecord hard-links immutable input ZIPs without creating a workDir lock file and preserves stored inputs on sibling failure", async (t) => {
  const seenInputs: {
    transform: string;
    inputIno: bigint;
    hasLock: boolean;
    workDir: string;
  }[] = [];
  const { cli: baseCli } = transformCli((transform, _row, args) =>
    transform === "tax"
      ? outcome(args, "rejected", "NO_HOUSE_NUMBER")
      : undefined,
  );
  const inspectedCli: Cli = async (args, timeoutMs, env) => {
    if (args[0] === "transform") {
      const inputZip = cliFlag(args, "--input-zip");
      const workDir = dirname(inputZip);
      seenInputs.push({
        transform: cliFlag(args, "--transform"),
        inputIno: (await lstat(inputZip, { bigint: true })).ino,
        hasLock: existsSync(join(workDir, ".lock")),
        workDir,
      });
    }
    return baseCli(args, timeoutMs, env);
  };

  const n = await pinal(t, inspectedCli);
  const [id] = await n.seed(["P-1"]);
  const storedZip = n.zip(id);
  const storedIno = (await lstat(storedZip, { bigint: true })).ino;

  await n.drain();

  assert.equal(seenInputs.length, 3);
  for (const seen of seenInputs) {
    assert.equal(
      seen.inputIno,
      storedIno,
      `expected ${seen.transform} input.zip to hard-link stored input inode`,
    );
    assert.equal(
      seen.hasLock,
      false,
      `expected no .lock file in UUID-unique workDir for ${seen.transform}`,
    );
    assert.equal(existsSync(seen.workDir), false, "workDir cleaned up");
  }
  // Rejected tax transform retains the stored input ZIP intact with nlink === 1.
  const afterStat = await lstat(storedZip, { bigint: true });
  assert.equal(afterStat.ino, storedIno);
  assert.equal(afterStat.nlink, 1n);
  assert.equal(await readFile(storedZip, "utf8"), "P-1");
});

test("verify(c) avoids repeated full-config JSON.stringify across records while still detecting config and enabled changes immediately", async (t) => {
  const { cli } = transformCli();
  const root = await tmpRoot(t, "verify-cache-");
  const plan = pinalPlan(COMMIT_A);
  const largePad = "x".repeat(4096);
  let liveCfg!: Awaited<ReturnType<typeof setupSharedNode>>["cfg"];
  const setup = await setupSharedNode(
    root,
    "pinal",
    {
      ...pinalConfig(join(root, "unused.csv")),
      params: { bulk: largePad },
      retryMs: 1000,
    },
    cli,
    undefined,
    undefined,
    async () => liveCfg,
  );
  liveCfg = setup.cfg;
  const db = openMigratedCounty(t, root, plan);
  const rows = countyRows(db);
  await seedRecords(
    root,
    db,
    plan,
    Array.from({ length: 10 }, (_, i) => `P-${i}`),
  );

  // Count how many times JSON.stringify serializes an object carrying the large county params.
  const origStringify = JSON.stringify;
  let largeSerializations = 0;
  t.mock.method(
    JSON,
    "stringify",
    (...args: Parameters<typeof JSON.stringify>) => {
      const out = origStringify(...args);
      if (typeof out === "string" && out.length >= largePad.length)
        largeSerializations++;
      return out;
    },
  );

  await setup.h.invoke("RecordFeeder", plan.fips, "drain", {
    c: setup.c,
    plan,
  });
  assert.equal(rows.outputs("County").length, 10);
  // 10 records x 3 transforms calls verify() ~40+ times; cached verify should
  // serialize the full county config at most twice (once for current, once for c).
  assert.ok(
    largeSerializations <= 2,
    `expected <= 2 full-config serializations across 10 records, got ${largeSerializations}`,
  );

  // In-place enabled = false and generation bump are still detected immediately after warm-up.
  liveCfg.counties.pinal.enabled = false;
  await seedRecords(root, db, plan, ["P-disabled"], { firstIndex: 20 });
  await setup.h.invoke("RecordFeeder", plan.fips, "drain", {
    c: setup.c,
    plan,
  });
  assert.equal(rows.outputs("County").length, 10);

  liveCfg.counties.pinal.enabled = true;
  liveCfg.counties.pinal.generation = 2;
  await setup.h.invoke("RecordFeeder", plan.fips, "drain", {
    c: setup.c,
    plan,
  });
  assert.equal(rows.outputs("County").length, 10);
  liveCfg.counties.pinal.generation = 1;

  // Replacing liveCfg with a changed county param rejects.
  liveCfg = {
    ...liveCfg,
    counties: {
      ...liveCfg.counties,
      pinal: {
        ...liveCfg.counties.pinal,
        params: { bulk: largePad + "changed" },
      },
    },
  };
  await setup.h.invoke("RecordFeeder", plan.fips, "drain", {
    c: setup.c,
    plan,
  });
  assert.equal(rows.outputs("County").length, 10);
});

test("nextRecords reuses cached prepared SQLite statements per DB instance across varying running sets", async (t) => {
  const root = await tmpRoot(t, "prepared-next-");
  const plan = pinalPlan(COMMIT_A);
  const db = openMigratedCounty(t, root, plan);
  const ids = await seedRecords(root, db, plan, ["P-1", "P-2", "P-3", "P-4"]);

  // Warm up cached statements with a non-empty running set.
  const first = nextRecords(db, plan, 1000, 1, [ids[0]], []);
  assert.deepEqual(
    first.map((r) => r.archiveId),
    [ids[1]],
  );

  // Subsequent calls with varying running/killed sets reuse the prepared statements.
  const prepare = t.mock.method(db.$client, "prepare");
  const second = nextRecords(db, plan, 2000, 1, [ids[0], ids[1]], []);
  assert.deepEqual(
    second.map((r) => r.archiveId),
    [ids[2]],
  );
  const third = nextRecords(db, plan, 3000, 1, [ids[0], ids[1]], [ids[2]]);
  assert.deepEqual(
    third.map((r) => r.archiveId),
    [ids[3]],
  );
  assert.equal(
    prepare.mock.callCount(),
    0,
    `expected 0 new prepare() calls after warm-up, got ${prepare.mock.callCount()}`,
  );
});

test("without redos, a search that finds nothing builds no redo queries", async (t) => {
  const root = await tmpRoot(t, "no-redos-");
  const plan = pinalPlan(COMMIT_A);
  const db = openMigratedCounty(t, root, plan);
  nextRecords(db, plan, 1000, 1);
  const prepare = t.mock.method(db.$client, "prepare");
  assert.deepEqual(nextRecords(db, plan, 1000, 1), []);
  assert.ok(prepare.mock.callCount() <= 1);
});

type CombinedSuccessReport = Record<string, unknown> & {
  validation?: Record<string, unknown>;
};

const combinedOkReport = (
  inputZip: string,
  outputZip: string,
  transform: string,
  env?: NodeJS.ProcessEnv,
): CombinedSuccessReport => ({
  ...fakeTransformReport(pinalMeta(transform, env)).report,
  input_zip: inputZip,
  output_zip: outputZip,
  files: ["data/record.json"],
  validation: { valid: true, data_groups: 1, error_count: 0, errors: [] },
});

test("combined transform --validate runs in one CLI call on elephant-cli >= 2.18.0 without validate.csv and rejects missing or non-passing validation blocks", async (t) => {
  const badSuccess: Record<string, (r: CombinedSuccessReport) => void> = {
    MISSING_VALIDATION: (r) => {
      delete r.validation;
    },
    ZERO_GROUPS: (r) => {
      r.validation!.data_groups = 0;
    },
    EXIT0_INVALID_PII: (r) => {
      r.validation = {
        valid: false,
        data_groups: 1,
        error_count: 1,
        errors: [{ current_value: "John Doe Secret" }],
      };
    },
    MISSING_INPUT_ZIP: (r) => {
      delete r.input_zip;
    },
  };
  for (const version of ["2.18.0", "2.18.0-local"]) {
    const invocations: string[][] = [];
    const cli: Cli = async (args, _timeout, env) => {
      invocations.push([...args]);
      if (args[0] === "validate")
        throw Error("standalone validate must not be called on >= 2.18.0");
      assert.equal(args[0], "transform");
      assert.ok(args.includes("--validate"), "expected --validate flag");
      const inputZip = cliFlag(args, "--input-zip");
      const outputZip = cliFlag(args, "--output-zip");
      const transform = cliFlag(args, "--transform");
      const row = await readFile(inputZip, "utf8");
      await writeFile(outputZip, `tx:${transform}:${row}`);
      const report = combinedOkReport(inputZip, outputZip, transform, env);
      if (transform === "tax") badSuccess[row]?.(report);
      return { ok: true, report };
    };

    const n = await pinal(t, cli, undefined, undefined, version);
    const badNames = Object.keys(badSuccess);
    const [okId, ...badIds] = await n.seed(["P-1", ...badNames]);

    await n.drain();

    assert.ok(
      invocations.every(
        (a) =>
          a[0] === "transform" &&
          a.includes("--validate") &&
          !a.includes("--output-csv"),
      ),
      "every CLI call must be combined transform --validate without --output-csv",
    );
    // P-1 completes in 3 combined calls (1 per transform, 0 validate calls).
    assert.equal(n.step(okId, "county").status, "completed");
    assert.equal(n.step(okId, "tax").status, "completed");
    assert.equal(n.step(okId, "sales_history").status, "completed");
    const taxOut = n.outputs("Tax").find(from(okId))!;
    assert.equal(taxOut.cliVersion, version);
    assert.equal(
      taxOut.scriptPath,
      "states/AZ/Pinal/transforms/tax/handler.js",
    );
    // Missing, incomplete, or non-passing validation blocks on exit 0 must never be stored or leak PII.
    for (const [i, name] of badNames.entries()) {
      const badTax = n.step(badIds[i], "tax");
      assert.equal(badTax.status, "rejected", name);
      assert.equal(badTax.reason, "RETRY_EXHAUSTED", name);
      assert.equal(badTax.unknownAttempts, 3, name);
      assert.doesNotMatch(badTax.lastError!, /John Doe/, name);
      assert.equal(n.outputs("Tax").find(from(badIds[i])), undefined, name);
    }
  }
});

test("combined transform --validate maps genuine invalid output identically to standalone validate and rejects malformed failure reports without leaking PII", async (t) => {
  type CombinedReport = Record<string, unknown> & {
    script: Record<string, unknown>;
    validation: Record<string, unknown>;
  };
  const invalidReport = (
    inputZip: string,
    transform: string,
    env?: NodeJS.ProcessEnv,
  ): CombinedReport => ({
    // Put validation first so unredacted JSON.stringify().slice(0, 300) would expose current_value.
    validation: {
      valid: false,
      data_groups: 1,
      error_count: 2,
      errors: [
        {
          current_value: "John Doe Secret",
          property_cid: "bafkprop",
          data_group_cid: "bafkgroup",
          file_path: "data/property.json",
          error_path: "/property_type",
          error_message: "invalid enum value",
        },
      ],
    },
    ...fakeTransformReport(pinalMeta(transform, env)).report,
    input_zip: inputZip,
  });

  const malformed: Record<
    string,
    (r: CombinedReport, outputZip: string) => unknown
  > = {
    "error_count zero": (r) => {
      r.validation.error_count = 0;
    },
    "validation error field": (r) => {
      r.validation.error = "schema load failed";
    },
    "missing mode": (r) => {
      delete r.mode;
    },
    "missing input_zip": (r) => {
      delete r.input_zip;
    },
    "wrong input_zip": (r) => {
      r.input_zip = "/wrong/input.zip";
    },
    "wrong commit": (r) => {
      r.script.commit = COMMIT_B;
    },
    "output_zip in report": (r, outputZip) => {
      r.output_zip = outputZip;
    },
    "array-shaped report with PII": () => [
      { current_value: "John Doe Secret" },
    ],
    "output zip written on disk": async (_r, outputZip) => {
      await writeFile(outputZip, "unexpected-invalid-zip");
    },
  };

  let validateCalls = 0;
  const cli: Cli = async (args, _timeout, env) => {
    if (args[0] === "validate") {
      validateCalls++;
      return validateOk();
    }
    assert.equal(args[0], "transform");
    assert.ok(args.includes("--validate"));
    const inputZip = cliFlag(args, "--input-zip");
    const outputZip = cliFlag(args, "--output-zip");
    const transform = cliFlag(args, "--transform");
    const row = await readFile(inputZip, "utf8");
    if (transform === "tax" && (row === "GENUINE_INVALID" || malformed[row])) {
      const base = invalidReport(inputZip, transform, env);
      const replaced = await malformed[row]?.(base, outputZip);
      const report = replaced ?? base;
      // Verify the unredacted fixture would expose PII within the 300-char limit.
      assert.match(JSON.stringify(report).slice(0, 300), /John Doe/);
      return { ok: false, report };
    }
    await writeFile(outputZip, `tx:${transform}:${row}`);
    return {
      ok: true,
      report: combinedOkReport(inputZip, outputZip, transform, env),
    };
  };

  const n = await pinal(t, cli, undefined, undefined, "2.18.0");
  const badNames = Object.keys(malformed);
  const [genuineId, ...badIds] = await n.seed(["GENUINE_INVALID", ...badNames]);

  await n.drain();

  assert.equal(validateCalls, 0);
  const genuine = n.step(genuineId, "tax");
  assert.equal(genuine.status, "rejected");
  assert.equal(genuine.reason, "VALIDATION_FAILED");
  assert.equal(
    genuine.lastError,
    "validate failed: valid=false error_count=2 data_groups=1",
  );
  assert.doesNotMatch(genuine.lastError!, /John Doe/);
  assert.equal(genuine.attempts, 1);
  assert.equal(genuine.unknownAttempts, null);
  assert.equal(genuine.completedAt, null);
  assert.equal(n.outputs("Tax").length, 0);
  assert.equal(n.outputs("County").length, 1 + badNames.length);

  for (const [i, name] of badNames.entries()) {
    const step = n.step(badIds[i], "tax");
    assert.equal(step.status, "rejected", name);
    assert.equal(step.reason, "RETRY_EXHAUSTED", name);
    assert.equal(step.unknownAttempts, 3, name);
    assert.doesNotMatch(step.lastError!, /John Doe/, name);
  }
});

test("combined transform --validate preserves manifest outcomes and retries dependency_unavailable without burning unknownAttempts", async (t) => {
  let retries = 0;
  let depThrown = 0;
  let depReport = 0;
  let validateCalls = 0;
  const cli: Cli = async (args, _timeout, env) => {
    if (args[0] === "validate") {
      validateCalls++;
      return validateOk();
    }
    assert.ok(args.includes("--validate"));
    const transform = cliFlag(args, "--transform");
    const inputZip = cliFlag(args, "--input-zip");
    const outputZip = cliFlag(args, "--output-zip");
    const row = await readFile(inputZip, "utf8");
    if (transform === "sales_history")
      return outcome(args, "skipped", "NO_QUALIFYING_SALE");
    if (transform === "tax" && row === "P-REJECT")
      return outcome(args, "rejected", "NO_HOUSE_NUMBER");
    if (transform === "tax" && row === "P-BLOCK")
      return outcome(args, "blocked", "INCOMPATIBLE_HANDLER");
    if (transform === "county" && row === "P-RETRY" && retries++ < 2)
      return outcome(args, "retryable", "TEMPORARY_UNAVAILABLE");
    if (transform === "county" && row === "DEP_THROWN" && depThrown++ < 4) {
      throw cliError("elephant-cli transform could not run: schema down", {
        error: "schema cache unreachable",
        error_kind: "dependency_unavailable",
      });
    }
    if (transform === "county" && row === "DEP_REPORT" && depReport++ < 4) {
      return {
        ok: false,
        report: {
          error: "schema cache unreachable",
          error_kind: "dependency_unavailable",
        },
      };
    }
    if (transform === "county" && row === "PLAIN_CRASH") {
      throw cliError("elephant-cli transform could not run: internal crash", {
        error: "unexpected internal crash",
      });
    }
    await writeFile(outputZip, `tx:${transform}:${row}`);
    return {
      ok: true,
      report: combinedOkReport(inputZip, outputZip, transform, env),
    };
  };

  const n = await pinal(t, cli, undefined, undefined, "2.18.0");
  const [retryId, rejectId, blockId, depThrownId, depReportId, crashId] =
    await n.seed([
      "P-RETRY",
      "P-REJECT",
      "P-BLOCK",
      "DEP_THROWN",
      "DEP_REPORT",
      "PLAIN_CRASH",
    ]);

  await n.feed();

  assert.equal(validateCalls, 0);
  assert.equal(n.step(retryId, "county").status, "completed");
  assert.equal(n.step(retryId, "county").attempts, 3);
  assert.equal(n.step(rejectId, "tax").status, "rejected");
  assert.equal(n.step(rejectId, "tax").reason, "NO_HOUSE_NUMBER");
  assert.equal(n.step(blockId, "tax").status, "blocked");
  assert.equal(n.step(blockId, "tax").reason, "INCOMPATIBLE_HANDLER");
  assert.equal(n.step(retryId, "sales_history").status, "skipped");
  assert.equal(n.step(retryId, "sales_history").reason, "NO_QUALIFYING_SALE");
  for (const id of [depThrownId, depReportId]) {
    const step = n.step(id, "county");
    assert.equal(step.status, "completed");
    assert.equal(step.attempts, 5);
    assert.equal(step.unknownAttempts, null);
  }
  const crashed = n.step(crashId, "county");
  assert.equal(crashed.status, "rejected");
  assert.equal(crashed.reason, "RETRY_EXHAUSTED");
  assert.equal(crashed.unknownAttempts, 3);
});

test("elephant-cli < 2.18.0 falls back cleanly to two-step transform + validate without extra failed attempts", async (t) => {
  for (const version of ["2.17.3", "2.17.3-local", "2.18.0-rc.1-local"]) {
    const invocations: string[][] = [];
    const cli: Cli = async (args, _timeout, env) => {
      invocations.push([...args]);
      if (args[0] === "validate") {
        assert.ok(cliFlag(args, "--output-csv").endsWith("validate.csv"));
        const body = await readFile(args[1], "utf8");
        if (body === "tx:tax:P-INVALID")
          return { ok: false, report: { ...invalid, error_count: 2 } };
        return validateOk();
      }
      assert.equal(args[0], "transform");
      assert.equal(
        args.includes("--validate"),
        false,
        `must not pass --validate to ${version}`,
      );
      const transform = cliFlag(args, "--transform");
      const row = await readFile(cliFlag(args, "--input-zip"), "utf8");
      await writeFile(cliFlag(args, "--output-zip"), `tx:${transform}:${row}`);
      return fakeTransformReport(pinalMeta(transform, env));
    };

    const n = await pinal(t, cli, undefined, undefined, version);
    const [okId, invalidId] = await n.seed(["P-1", "P-INVALID"]);
    await n.drain();

    // 2 records x 3 transforms x (1 transform + 1 validate) = 12 calls, zero retries.
    assert.equal(invocations.length, 12, version);
    assert.equal(
      invocations.filter((a) => a[0] === "transform").length,
      6,
      version,
    );
    assert.equal(
      invocations.filter((a) => a[0] === "validate").length,
      6,
      version,
    );
    assert.equal(n.step(okId, "tax").status, "completed");
    assert.equal(n.step(okId, "tax").attempts, 1);
    const bad = n.step(invalidId, "tax");
    assert.equal(bad.status, "rejected");
    assert.equal(bad.reason, "VALIDATION_FAILED");
    assert.equal(
      bad.lastError,
      "validate failed: valid=false error_count=2 data_groups=1",
    );
    assert.equal(bad.attempts, 1);
  }
});

test("OCR transforms on elephant-cli >= 2.18.0 use combined transform --validate with ELEPHANT_CLI_SERVE=0 and zero validate calls", async (t) => {
  const ocrPlan = {
    ...pinalPlan(COMMIT_A),
    dataGroups: ["County", "Mortgage"],
    transforms: {
      county: { dataset: "parcel_detail" },
      loans: { dataset: "parcel_detail" },
    },
    publications: {
      County: ["county"],
      Mortgage: ["loans"],
    },
  };
  const calls: {
    cmd: string;
    transform?: string;
    hasValidate: boolean;
    serveEnv: string | undefined;
  }[] = [];
  const cli: Cli = async (args, _timeout, env) => {
    calls.push({
      cmd: args[0],
      transform:
        args[0] === "transform" ? cliFlag(args, "--transform") : undefined,
      hasValidate: args.includes("--validate"),
      serveEnv: env?.ELEPHANT_CLI_SERVE,
    });
    if (args[0] === "validate")
      throw Error(
        "standalone validate must not be called for OCR on >= 2.18.0",
      );
    const transform = cliFlag(args, "--transform");
    const inputZip = cliFlag(args, "--input-zip");
    const outputZip = cliFlag(args, "--output-zip");
    const row = await readFile(inputZip, "utf8");
    const base = {
      ...fakeTransformReport({
        transform,
        dataset: "parcel_detail",
        dataGroup: transform === "county" ? "County" : "Mortgage",
        state: ocrPlan.state,
        county: ocrPlan.scriptCounty,
        commit: env?.ELEPHANT_CLI_CONFIGURATIONS_REF,
      }).report,
      input_zip: inputZip,
    };
    if (transform === "loans" && row === "OCR-BAD") {
      return {
        ok: false,
        report: {
          ...base,
          validation: {
            valid: false,
            data_groups: 1,
            error_count: 1,
            errors: [],
          },
        },
      };
    }
    await writeFile(outputZip, `tx:${transform}:${row}`);
    return {
      ok: true,
      report: {
        ...base,
        output_zip: outputZip,
        files: ["data/loan_1.json"],
        validation: { valid: true, data_groups: 1, error_count: 0, errors: [] },
      },
    };
  };

  const root = await tmpRoot(t, "ocr-combined-");
  const { c, h } = await setupSharedNode(
    root,
    "pinal",
    {
      ...pinalConfig(join(root, "unused.csv")),
      dataGroups: ["County", "Mortgage"],
      retryMs: 1000,
    },
    cli,
    undefined,
    undefined,
    undefined,
    undefined,
    { transformConcurrency: 4, ocrTransformConcurrency: 1 },
    "2.18.0",
  );
  const db = openMigratedCounty(t, root, ocrPlan);
  const rows = countyRows(db);
  const [okId, badId] = await seedRecords(root, db, ocrPlan, [
    "OCR-OK",
    "OCR-BAD",
  ]);

  await h.invoke("RecordFeeder", ocrPlan.fips, "drain", { c, plan: ocrPlan });

  assert.equal(calls.filter((x) => x.cmd === "validate").length, 0);
  const ocrCalls = calls.filter((x) => x.transform === "loans");
  assert.equal(ocrCalls.length, 2);
  assert.ok(ocrCalls.every((x) => x.hasValidate && x.serveEnv === "0"));
  const fastCalls = calls.filter((x) => x.transform === "county");
  assert.equal(fastCalls.length, 2);
  assert.ok(fastCalls.every((x) => x.hasValidate && x.serveEnv === undefined));
  assert.equal(rows.step(okId, "loans").status, "completed");
  assert.equal(rows.step(badId, "loans").status, "rejected");
  assert.equal(rows.step(badId, "loans").reason, "VALIDATION_FAILED");
  assert.equal(rows.outputs("Mortgage").length, 1);
  assert.equal(rows.outputs("County").length, 2);
});
