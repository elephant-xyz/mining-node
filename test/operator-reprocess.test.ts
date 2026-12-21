import assert from "node:assert/strict";
import { readFile, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { and, eq } from "drizzle-orm";
import { readConfig } from "../src/config.ts";
import { county, publications, records, steps } from "../src/county-schema.ts";
import {
  transformWorkerKey,
  type TransformReprocessResult,
} from "../src/dataset-dispatch.ts";
import type { Cli } from "../src/mortgage-publish.ts";
import { ownerKey } from "../src/shared-publisher.ts";
import {
  cliFlag,
  COMMIT_A,
  COMMIT_B,
  drainSent,
  fakeTransformOutcomeReport,
  fakeTransformReport,
  openMigratedCounty,
  pinalConfig,
  pinalMeta,
  pinalPlan,
  planReport,
  reprocessReq,
  seedRecords,
  setupSharedNode,
  tmpRoot,
  validateOk,
  writeOwner,
  type HarnessHooks,
} from "./shared-input-harness.ts";

type Decision =
  | { outcome: "skipped" | "rejected" | "blocked"; reason: string }
  | { error: string }
  | void;

const reject = { outcome: "rejected", reason: "NO_HOUSE_NUMBER" } as const;
const block = { outcome: "blocked", reason: "INCOMPATIBLE_HANDLER" } as const;

const rejectsWith = (code: number, re = /./) => ({ code, message: re });

/** A node whose county is planned and migrated, with nothing fetched yet. */
async function pinal(
  t: TestContext,
  decide: (transform: string, row: string) => Decision,
  { hooks, migrated = true }: { hooks?: HarnessHooks; migrated?: boolean } = {},
) {
  const plan = pinalPlan(COMMIT_A);
  const root = await tmpRoot(t, "reprocess-");
  const list = join(root, "pinal.csv");
  await writeFile(list, "parcel_id\nP-1\n");
  const node = {
    plan,
    config: {
      enabled: true,
      owner: "studio",
      generation: 1,
      ...pinalConfig(list),
      retryMs: 1000,
    } as Record<string, unknown>,
    otherCounties: {},
  };
  const calls: string[] = [];
  const cli: Cli = async (args, _timeout, env) => {
    if (args[0] === "prepare")
      return { ok: true, report: planReport(node.plan) };
    if (args[0] === "validate") return validateOk();
    const transform = cliFlag(args, "--transform");
    const inputZip = cliFlag(args, "--input-zip");
    const row = await readFile(inputZip, "utf8");
    calls.push(`${transform}:${row}`);
    const decision = decide(transform, row);
    if (decision && "error" in decision)
      return { ok: false, report: { error: decision.error } };
    const meta = pinalMeta(transform, env);
    if (decision)
      return fakeTransformOutcomeReport({ inputZip, ...meta, ...decision });
    await writeFile(cliFlag(args, "--output-zip"), `tx:${transform}:${row}`);
    return fakeTransformReport(meta);
  };
  const { c, h, ownerFile } = await setupSharedNode(
    root,
    "pinal",
    node.config,
    cli,
    hooks,
    undefined,
    async () =>
      readConfig(
        JSON.stringify({
          nodeId: "studio",
          storage: { provider: "filesystem", root },
          counties: { pinal: node.config, ...node.otherCounties },
        }),
      ),
  );
  const db = openMigratedCounty(t, root, plan);
  if (!migrated) db.update(county).set({ migratedAt: null }).run();
  const reconcile = () => h.invoke("HarvestFleet", "studio", "reconcile");
  await reconcile();
  h.sent.length = 0;
  return {
    root,
    node,
    calls,
    h,
    db,
    ownerFile,
    reconcile,
    seed: (rows: string[]) => seedRecords(root, db, plan, rows),
    feed: () => h.invoke("RecordFeeder", plan.fips, "run", { c, plan }),
    /** Runs the feeder only if something asked for it. */
    feedIfSent: () => drainSent(h, (m) => m.to === "RecordFeeder"),
    reprocess: (
      transform: string,
      archiveId: string,
      requestId: string,
      overrides?: Record<string, unknown>,
    ) =>
      h.invoke<TransformReprocessResult>(
        "TransformWorker",
        workerKey(transform),
        "reprocess",
        reprocessReq(archiveId, requestId, overrides),
      ),
    step: (archiveId: string, transform: string) =>
      db
        .select()
        .from(steps)
        .where(
          and(eq(steps.archiveId, archiveId), eq(steps.transformId, transform)),
        )
        .get()!,
    record: (archiveId: string) =>
      db.select().from(records).where(eq(records.archiveId, archiveId)).get()!,
    outputs: (group: string) =>
      db
        .select()
        .from(publications)
        .where(eq(publications.publicationGroup, group))
        .all(),
  };
}

const workerKey = (transform: string) =>
  transformWorkerKey("04021", "parcel_detail", transform, COMMIT_A);

test("reprocessing a rejected record runs only that transform and then frees the input", async (t) => {
  let fixed = false;
  const n = await pinal(t, (transform) =>
    transform === "tax" && !fixed ? reject : undefined,
  );
  const [id] = await n.seed(["P-1"]);
  await n.feed();
  assert.equal(n.record(id).cleanupPhase, null);
  fixed = true;

  const result = await n.reprocess("tax", id, "op-1", {
    expectedReason: "NO_HOUSE_NUMBER",
  });

  assert.deepEqual(result, {
    duplicate: false,
    requestId: "op-1",
    archiveId: id,
    datasetId: "parcel_detail",
    transformId: "tax",
    publicationGroup: "Tax",
    configCommit: COMMIT_A,
    previousStatus: "rejected",
    previousReason: "NO_HOUSE_NUMBER",
    branchResumed: false,
    woken: true,
    reprocessedAt: result.reprocessedAt,
  });
  assert.equal(await n.feedIfSent(), 1);
  assert.deepEqual(n.calls.toSorted(), [
    "county:P-1",
    "sales_history:P-1",
    "tax:P-1",
    "tax:P-1",
  ]);
  const tax = n.step(id, "tax");
  assert.equal(tax.status, "completed");
  assert.equal(tax.reprocessCount, 1);
  assert.equal(tax.reprocessedAt, result.reprocessedAt);
  assert.equal(n.outputs("Tax").length, 1);
  assert.equal(n.record(id).cleanupPhase, "deleted");
});

test("reprocessing after repeated failures allows three new attempts", async (t) => {
  const n = await pinal(t, (transform) =>
    transform === "tax" ? { error: "boom" } : undefined,
  );
  const [id] = await n.seed(["P-1"]);
  await n.feed();
  const taxCalls = () => n.calls.filter((c) => c === "tax:P-1").length;
  assert.equal(taxCalls(), 3);

  await n.reprocess("tax", id, "op-1", { expectedReason: "RETRY_EXHAUSTED" });
  await n.feedIfSent();

  assert.equal(taxCalls(), 6);
  assert.equal(n.step(id, "tax").reason, "RETRY_EXHAUSTED");
});

test("only the blocked record resumes a paused transform", async (t) => {
  let decision: Decision = reject;
  const n = await pinal(t, (transform) =>
    transform === "tax" ? decision : undefined,
  );
  const [rejected] = await n.seed(["P-1"]);
  await n.feed();
  decision = block;
  const [blocked, waiting] = await seedRecords(
    n.root,
    n.db,
    n.node.plan,
    ["P-2", "P-3"],
    { firstIndex: 2 },
  );
  await n.feed();
  const paused = [blocked, waiting].find(
    (id) => n.step(id, "tax").status === "blocked",
  )!;
  decision = undefined;

  const other = await n.reprocess("tax", rejected, "op-1");
  assert.equal(other.woken, false);
  assert.equal(other.branchResumed, false);
  assert.equal(await n.feedIfSent(), 0);
  await n.feed();
  assert.equal(n.outputs("Tax").length, 0);

  const resumed = await n.reprocess("tax", paused, "op-2", {
    expectedStatus: "blocked",
  });
  assert.equal(resumed.woken, true);
  assert.equal(resumed.branchResumed, true);
  await n.feedIfSent();
  assert.equal(n.outputs("Tax").length, 3);
});

test("a repeated request changes nothing, even after the record fails again", async (t) => {
  const n = await pinal(t, (transform) =>
    transform === "tax" ? reject : undefined,
  );
  const [id] = await n.seed(["P-1"]);
  await n.feed();
  const first = await n.reprocess("tax", id, "op-1");
  await assert.rejects(
    n.reprocess("tax", id, "op-other"),
    rejectsWith(412, /is ready, expected rejected/),
  );
  await n.feedIfSent();
  assert.equal(n.step(id, "tax").status, "rejected");

  assert.deepEqual(await n.reprocess("tax", id, "op-1"), {
    ...first,
    duplicate: true,
  });

  assert.equal(await n.feedIfSent(), 0);
  assert.equal(n.step(id, "tax").status, "rejected");
  await assert.rejects(
    n.reprocess("tax", id, "op-1", { expectedReason: "NO_HOUSE_NUMBER" }),
    rejectsWith(409, /Conflicting reuse/),
  );
});

test("a reprocess step that runs twice after a crash resets the record once", async (t) => {
  const n = await pinal(
    t,
    (transform) => (transform === "tax" ? reject : undefined),
    { hooks: { repeatRun: (service) => service === "TransformWorker" } },
  );
  const [id] = await n.seed(["P-1"]);
  await n.feed();

  await n.reprocess("tax", id, "op-1");

  assert.equal(n.step(id, "tax").status, "ready");
  assert.equal(n.step(id, "tax").reprocessCount, 1);
});

test("reprocess refuses records it must not run again", async (t) => {
  const n = await pinal(t, (transform, row) => {
    if (transform !== "tax") return;
    if (row === "P-SKIP") return { ...reject, outcome: "skipped" };
    if (row !== "P-DONE") return reject;
  });
  const [skipped, done, rejected] = await n.seed(["P-SKIP", "P-DONE", "P-REJ"]);
  await n.feed();
  const [ready] = await seedRecords(n.root, n.db, n.node.plan, ["P-NEW"], {
    firstIndex: 4,
  });
  let seq = 0;
  const call = (archiveId: string, overrides?: Record<string, unknown>) =>
    n.reprocess("tax", archiveId, "r-" + ++seq, overrides);

  await assert.rejects(call(ready), rejectsWith(412, /is ready, expected/));
  await assert.rejects(
    call(rejected, { expectedReason: "VALIDATION_FAILED" }),
    rejectsWith(412, /NO_HOUSE_NUMBER/),
  );
  for (const id of [skipped, done])
    await assert.rejects(call(id), rejectsWith(409, /cleanup is deleted/));
  await assert.rejects(
    call("s-" + "0".repeat(64)),
    rejectsWith(404, /Unknown input/),
  );

  // Malformed requests and keys.
  await assert.rejects(
    call(rejected, { expectedStatus: "skipped" }),
    rejectsWith(400),
  );
  await assert.rejects(call(rejected, { extra: 1 }), rejectsWith(400));
  await assert.rejects(
    call(rejected, { configCommit: COMMIT_B }),
    rejectsWith(400),
  );
  await assert.rejects(
    n.h.invoke(
      "TransformWorker",
      "bad-key",
      "reprocess",
      reprocessReq(rejected, "r-key"),
    ),
    rejectsWith(400),
  );

  // Another version's record, and a record that does not feed this transform.
  const change = (set: Partial<typeof records.$inferInsert>) =>
    n.db.update(records).set(set).where(eq(records.archiveId, rejected)).run();
  change({ configCommit: COMMIT_B });
  await assert.rejects(call(rejected), rejectsWith(409, /does not belong/));
  change({ configCommit: COMMIT_A, kind: "assembled", datasetId: "other" });
  await assert.rejects(call(rejected), rejectsWith(409, /does not belong/));
  change({ kind: "source", datasetId: null });
  n.db.delete(steps).where(eq(steps.archiveId, ready)).run();
  await assert.rejects(call(ready), rejectsWith(404, /missing transform/));

  assert.equal(n.step(rejected, "tax").status, "rejected");
  assert.equal(await n.feedIfSent(), 0);
});

test("reprocess refuses a record whose output already exists on the same version", async (t) => {
  let fixed = false;
  const n = await pinal(t, (transform) =>
    transform === "sales_history" || (transform === "tax" && !fixed)
      ? reject
      : undefined,
  );
  const [id] = await n.seed(["P-1"]);
  await n.feed();
  fixed = true;
  await n.reprocess("tax", id, "op-1");
  await n.feedIfSent();
  n.db
    .update(steps)
    .set({ status: "rejected" })
    .where(eq(steps.transformId, "tax"))
    .run();

  await assert.rejects(
    n.reprocess("tax", id, "op-2"),
    rejectsWith(409, /Validated output already exists/),
  );

  // The same slot written by another version does not count.
  n.db
    .update(publications)
    .set({ configCommit: COMMIT_B })
    .where(eq(publications.publicationGroup, "Tax"))
    .run();
  assert.equal((await n.reprocess("tax", id, "op-3")).woken, true);
});

test("reprocess checks owner, generation, configuration and the current plan", async (t) => {
  let takeOver = false;
  const n = await pinal(
    t,
    (transform) => (transform === "tax" ? reject : undefined),
    {
      hooks: {
        beforeRun: async (service, _key, name) => {
          if (service !== "TransformWorker" || name !== "verify-owner") return;
          if (takeOver) await writeOwner(n.ownerFile, "other-node", 2);
        },
      },
    },
  );
  const [id] = await n.seed(["P-1"]);
  await n.feed();
  let seq = 0;
  const call = (overrides?: Record<string, unknown>) =>
    n.reprocess("tax", id, "g-" + ++seq, overrides);

  await assert.rejects(call({ owner: "other" }), rejectsWith(403));
  await assert.rejects(call({ generation: 2 }), rejectsWith(403));
  await assert.rejects(
    call({ county: "elsewhere" }),
    rejectsWith(409, /pinned plan missing/),
  );

  n.node.config.enabled = false;
  await assert.rejects(call(), rejectsWith(403));
  n.node.config.enabled = true;

  n.node.otherCounties = {
    "pinal-legacy": {
      enabled: true,
      owner: "studio",
      generation: 1,
      state: "AZ",
      fips: "04021",
      site: "pinal-legacy",
      dataGroup: "Tax",
      hosts: ["legacy.example.org"],
      prepare: { source: "legacy.example.org", list: "/unused.csv" },
    },
  };
  await assert.rejects(call(), rejectsWith(403, /Ambiguous/));
  n.node.otherCounties = {};

  await writeOwner(n.ownerFile, "other-node", 2);
  await assert.rejects(call(), rejectsWith(403, /ownership marker/));
  await rm(join(n.root, ownerKey("pinal")));
  await assert.rejects(call(), rejectsWith(403));
  await writeOwner(n.ownerFile);

  // The owner changes after the first checks, just before the write.
  takeOver = true;
  await assert.rejects(call(), rejectsWith(403));
  takeOver = false;
  await writeOwner(n.ownerFile);

  n.node.config.dataGroups = ["County", "Tax"];
  await assert.rejects(call(), rejectsWith(409, /stale/));

  n.node.plan = {
    ...pinalPlan(COMMIT_B),
    dataGroups: ["County", "Tax"],
    transforms: {
      county: { dataset: "parcel_detail" },
      tax: { dataset: "parcel_detail" },
    },
    publications: { County: ["county"], Tax: ["tax"] },
  };
  await n.h.invoke("HarvestFleet", "studio", "sourceDone", {
    name: "pinal",
    sourceId: "assessor",
    again: false,
  });
  await n.reconcile();
  await assert.rejects(call(), rejectsWith(409, /does not match requested/));

  assert.equal(n.step(id, "tax").status, "rejected");
  assert.equal(n.step(id, "tax").reprocessCount, null);
});

test("reprocess waits until the county's old progress has been moved", async (t) => {
  const n = await pinal(t, () => {}, { migrated: false });
  const [id] = await n.seed(["P-1"]);
  n.db.update(steps).set({ status: "rejected" }).run();

  await assert.rejects(
    n.reprocess("tax", id, "op-1"),
    rejectsWith(503, /still being moved/),
  );

  assert.equal(n.step(id, "tax").status, "rejected");
});

test("waking a transform the old way does nothing", async (t) => {
  const n = await pinal(t, () => {});
  const [id] = await n.seed(["P-1"]);

  await n.h.invoke("TransformWorker", workerKey("tax"), "wake", {});

  assert.equal(n.h.sent.length, 0);
  assert.equal(n.step(id, "tax").status, "ready");
});

test("the fleet pass starts the feeder only when a record has something to do", async (t) => {
  const n = await pinal(t, () => {}, { migrated: false });
  const pass = async () => {
    n.h.sent.length = 0;
    n.h.advanceClock(120000);
    await n.reconcile();
    return n.h.sent.filter((m) => m.to === "RecordFeeder").map((m) => m.key);
  };
  await n.seed(["P-1"]);
  assert.deepEqual(await pass(), [], "waits for the migration");

  n.db.update(county).set({ migratedAt: 1 }).run();
  assert.deepEqual(await pass(), ["04021"]);
  await n.feedIfSent();
  assert.equal(n.outputs("Tax").length, 1);

  assert.deepEqual(await pass(), []);
});
