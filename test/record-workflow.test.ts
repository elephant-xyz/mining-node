import assert from "node:assert/strict";
import { existsSync } from "node:fs";
import { chmod, readFile, rm, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { test, type TestContext } from "node:test";
import { TerminalError } from "@restatedev/restate-sdk";
import { eq, inArray } from "drizzle-orm";
import {
  county,
  publications,
  records,
  requests,
  steps,
} from "../src/county-schema.ts";
import { createArtifactStore } from "../src/artifact-store.ts";
import { adoptConfig } from "../src/config-change.ts";
import { deleteInput } from "../src/input-cleanup.ts";
import type { Cli } from "../src/mortgage-publish.ts";
import { runnableSteps } from "../src/record-workflow.ts";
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
  openMigratedCounty,
  pinalConfig,
  pinalPlan,
  seedRecords,
  setupSharedNode,
  tmpRoot,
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
  ownerCacheMs?: number,
) {
  const plan = pinalPlan(COMMIT_A);
  const root = await tmpRoot(t, "record-workflow-");
  const { c, h, ownerFile } = await setupSharedNode(
    root,
    "pinal",
    { ...pinalConfig(join(root, "unused.csv")), retryMs: 1000 },
    cli,
    hooks,
    undefined,
    undefined,
    undefined,
    ownerCacheMs,
  );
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
    zip: (archiveId: string) => join(root, rows.record(archiveId).location),
    feed: () => h.invoke("RecordFeeder", plan.fips, "run", { c, plan }),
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
  const n = await pinal(t, cli, undefined, 0);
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
  const n = await pinal(
    t,
    cli,
    {
      beforeRun: async (_service, _key, name) => {
        if (name === "store-results" && ownerFile)
          await writeOwner(ownerFile, "studio", 2);
      },
    },
    0,
  );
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
  const { sql, params } = runnableSteps(db, plan, "s-1", 1).toSQL();
  const lookups = db.$client
    .prepare("EXPLAIN QUERY PLAN " + sql)
    .all(...(params as string[]))
    .map((row) => String(row.detail));
  assert.deepEqual(lookups, [
    "SEARCH steps USING INDEX sqlite_autoindex_steps_1 (archive_id=?)",
  ]);
});
