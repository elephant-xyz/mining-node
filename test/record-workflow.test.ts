import assert from "node:assert/strict";
import { existsSync } from "node:fs";
import { chmod, readFile, rm, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { test, type TestContext } from "node:test";
import { TerminalError } from "@restatedev/restate-sdk";
import { asc, eq, inArray } from "drizzle-orm";
import { county, publications, records, steps } from "../src/county-schema.ts";
import { createArtifactStore } from "../src/artifact-store.ts";
import { deleteInput } from "../src/input-cleanup.ts";
import type { Cli } from "../src/mortgage-publish.ts";
import {
  cliFlag,
  COMMIT_A,
  drainAll,
  fakeTransformOutcomeReport,
  fakeTransformReport,
  openMigratedCounty,
  pinalConfig,
  pinalMeta,
  pinalPlan,
  seedRecords,
  setupSharedNode,
  tmpRoot,
  validateOk,
  writeOwner,
  type HarnessHooks,
} from "./shared-input-harness.ts";

type Answer = Awaited<ReturnType<Cli>>;

/** A CLI whose transforms succeed unless `decide` answers for them. */
function transformCli(
  decide: (
    transform: string,
    row: string,
    args: string[],
  ) => Promise<Answer | void> | Answer | void = () => {},
) {
  const calls: string[] = [];
  const cli: Cli = async (args, _timeout, env) => {
    if (args[0] === "validate") return validateOk();
    assert.equal(args[0], "transform");
    const transform = cliFlag(args, "--transform");
    const row = await readFile(cliFlag(args, "--input-zip"), "utf8");
    calls.push(`${transform}:${row}`);
    const answer = await decide(transform, row, args);
    if (answer) return answer;
    await writeFile(cliFlag(args, "--output-zip"), `tx:${transform}:${row}`);
    return fakeTransformReport(pinalMeta(transform, env));
  };
  return { cli, calls };
}

const outcome = (
  args: string[],
  outcome: "skipped" | "rejected" | "blocked" | "retryable",
  reason: string,
) =>
  fakeTransformOutcomeReport({
    inputZip: cliFlag(args, "--input-zip"),
    ...pinalMeta(cliFlag(args, "--transform")),
    commit: COMMIT_A,
    outcome,
    reason,
  });

const from = (archiveId: string) => (o: typeof publications.$inferSelect) =>
  o.lineage.inputArchiveId === archiveId;

const crash = (error: string) => ({ ok: false as const, report: { error } });

async function pinal(t: TestContext, cli: Cli, hooks?: HarnessHooks) {
  const plan = pinalPlan(COMMIT_A);
  const root = await tmpRoot(t, "record-workflow-");
  const { c, h, ownerFile } = await setupSharedNode(
    root,
    "pinal",
    { ...pinalConfig(join(root, "unused.csv")), retryMs: 1000 },
    cli,
    hooks,
  );
  const db = openMigratedCounty(t, root, plan);
  return {
    root,
    c,
    h,
    db,
    plan,
    ownerFile,
    seed: (rows: string[], options?: Parameters<typeof seedRecords>[4]) =>
      seedRecords(root, db, plan, rows, options),
    feed: () => h.invoke("RecordFeeder", plan.fips, "run", { c, plan }),
    outputs: (group: string) =>
      db
        .select()
        .from(publications)
        .where(eq(publications.publicationGroup, group))
        .orderBy(asc(publications.position))
        .all(),
    record: (archiveId: string) =>
      db.select().from(records).where(eq(records.archiveId, archiveId)).get()!,
    zip: (archiveId: string) =>
      join(
        root,
        db.select().from(records).where(eq(records.archiveId, archiveId)).get()!
          .location,
      ),
    step: (archiveId: string, transform: string) =>
      db
        .select()
        .from(steps)
        .where(eq(steps.archiveId, archiveId))
        .all()
        .find((s) => s.transformId === transform)!,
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
      ? {
          ok: false,
          report: {
            command: "validate",
            valid: false,
            data_groups: 1,
            error_count: 2,
          },
        }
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

test("new records go before retries that are due", async (t) => {
  const order: string[] = [];
  const { cli } = transformCli((transform, row) => {
    if (transform === "county") order.push(row);
  });
  const n = await pinal(t, cli);
  const old = await n.seed(Array.from({ length: 8 }, (_, i) => "old-" + i));
  n.db
    .update(steps)
    .set({ status: "failed", nextRetryAt: 1, retryAttempt: 1 })
    .where(inArray(steps.archiveId, old))
    .run();
  await n.seed(
    Array.from({ length: 8 }, (_, i) => "new-" + i),
    { firstIndex: 9 },
  );

  await n.feed();

  assert.equal(order.length, 16);
  assert.ok(order.slice(0, 8).every((row) => row.startsWith("new-")));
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

test("an input ZIP is deleted once every reader has completed or skipped", async (t) => {
  const { cli } = transformCli((transform, row, args) =>
    transform === "sales_history"
      ? outcome(args, "skipped", "NO_QUALIFYING_SALE")
      : transform === "tax" && row === "P-2"
        ? outcome(args, "rejected", "NO_HOUSE_NUMBER")
        : undefined,
  );
  const n = await pinal(t, cli);
  const [done, rejected] = await n.seed(["P-1", "P-2"]);

  await n.feed();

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
  const deps = {
    db: n.db,
    fips: n.plan.fips,
    artifacts: createArtifactStore({ provider: "filesystem", root: n.root }),
    verify: async () => {},
  };
  const attempt = (now: number, verify = deps.verify) =>
    deleteInput({ ...deps, verify }, id, 1000, now);

  assert.deepEqual(await deleteInput(deps, "s-unknown", 1000, 1), {
    outcome: "missing",
  });
  const waiting = await attempt(1);
  assert.equal(waiting.outcome, "retained");
  assert.equal(waiting.retainedBy?.length, 3);

  const readers = n.db.select().from(steps).all();
  n.db.delete(steps).run();
  assert.equal((await attempt(1)).outcome, "retained");
  n.db.insert(steps).values(readers).run();

  n.db.update(steps).set({ status: "completed" }).run();
  assert.equal(
    (await attempt(1, () => Promise.reject(Error("moved")))).outcome,
    "owner_changed",
  );
  const { location } = n.record(id);
  n.db
    .update(records)
    .set({ location: location.replace(/s-./, "s-0") })
    .run();
  assert.equal((await attempt(1)).outcome, "retry_scheduled");
  n.db.update(records).set({ location }).run();
  assert.equal((await attempt(1000)).outcome, "backoff");
  await writeFile(zip, "changed");
  assert.equal((await attempt(1001)).outcome, "retry_scheduled");
  assert.match(n.record(id).cleanupError!, /mismatch/i);
  assert.equal(existsSync(zip), true);
  await rm(zip);
  assert.equal((await attempt(9999)).outcome, "already_missing");
  assert.equal((await attempt(9999)).outcome, "already_deleted");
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

  // Another sender's run in front of the continuation has nothing to add.
  await n.feed();
  assert.equal(calls.length, first);

  await drainAll(n.h);
  assert.equal(calls.length, 1560);
});
