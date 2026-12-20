import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { setTimeout as wait } from "node:timers/promises";
import { readConfig } from "../src/config.ts";
import type { CountyPlan } from "../src/county-plan.ts";
import {
  transformWorkerKey,
  type TransformReprocessResult,
  type TransformWorkerStatus,
} from "../src/dataset-dispatch.ts";
import {
  datasetTrackerKey,
  sourceArchiveKey,
  transformConsumerId,
  type DatasetTrackerStatus,
  type InputArchiveStatus,
  type TransformWorkPage,
} from "../src/input-state.ts";
import { start } from "../src/main.ts";
import type { Cli } from "../src/mortgage-publish.ts";
import {
  publicationHandoffKey,
  type PublicationHandoffPage,
} from "../src/publication-handoff.ts";
import { ownerKey } from "../src/shared-publisher.ts";
import {
  COMMIT_A,
  COMMIT_B,
  HOURLY_LIVE,
  advanceSource,
  archiveStatus,
  cliFlag,
  drainSent,
  fakeAtlas,
  fakePublishCli,
  fakeTransformOutcomeReport as outcomeReport,
  fakeTransformReport,
  handleFakeFetch,
  hillsboroughPlan,
  outputsCount,
  pinalConfig,
  pinalPlan,
  seedValidatedOutput,
  setupSharedNode,
  sha256,
  startRestate,
  tmpRoot,
  trackerStatus,
  validateOk,
  writeOwner,
  type RuntimeHarness,
} from "./shared-input-harness.ts";

const restateBin = process.env.RESTATE_SERVER;

const PINAL_GROUPS: Record<string, string> = {
  county: "County",
  tax: "Tax",
  sales_history: "Sales History",
};

const pinalMeta = (tid: string, env?: NodeJS.ProcessEnv) => ({
  transform: tid,
  dataset: "parcel_detail",
  dataGroup: PINAL_GROUPS[tid],
  state: "AZ",
  county: "Pinal",
  commit: env?.ELEPHANT_CLI_CONFIGURATIONS_REF,
});

const pinalPlanReport = (plan: CountyPlan) => ({
  command: "prepare",
  operation: "plan",
  input: {
    state: plan.state,
    county: plan.scriptCounty,
    data_groups: plan.dataGroups,
  },
  version: 1,
  config_commit: plan.configCommit,
  sources: plan.sources,
  datasets: plan.datasets,
  transforms: plan.transforms,
  publications: plan.publications,
});

const listWork = (
  h: RuntimeHarness,
  dsKey: string,
  transformId: string,
  statuses?: (
    | "ready"
    | "running"
    | "failed"
    | "completed"
    | "skipped"
    | "rejected"
    | "blocked"
  )[],
) =>
  h.invoke<TransformWorkPage>("DatasetTracker", dsKey, "listTransformWork", {
    transformId,
    ...(statuses ? { statuses } : {}),
  });

const workerStatus = (
  h: RuntimeHarness,
  fips: string,
  datasetId: string,
  transformId: string,
  commit = COMMIT_A,
) =>
  h.invoke<TransformWorkerStatus>(
    "TransformWorker",
    transformWorkerKey(fips, datasetId, transformId, commit),
    "status",
  );

const drainAll = (
  h: RuntimeHarness,
  opts?: { includeDelayed?: boolean; maxSteps?: number },
) =>
  drainSent(
    h,
    (m) =>
      m.to !== "HarvestFleet" && (Boolean(opts?.includeDelayed) || !m.delayMs),
    opts?.maxSteps ?? 100,
  );

test("operator reprocess recovers retained rejected record on same pin without refetch or repeating siblings, then cleans up input", async (t) => {
  const root = await tmpRoot(t, "reprocess-rejected-");
  const listPath = join(root, "pinal.csv");
  await writeFile(listPath, "parcel_id\nP-1\n");

  const plan = pinalPlan(COMMIT_A);
  let fetches = 0;
  let rejectTax = true;
  const attempts: Record<string, number> = {
    county: 0,
    tax: 0,
    sales_history: 0,
  };
  const { cli: pubCli } = fakePublishCli(pinalPlanReport(plan));
  const atlasMock = fakeAtlas();

  const cli: Cli = async (args, timeout, env) => {
    if (args[0] === "prepare" && args[1] === "fetch") {
      fetches++;
      return handleFakeFetch(args, (row) => row);
    }
    if (args[0] === "transform") {
      const tid = cliFlag(args, "--transform");
      attempts[tid] = (attempts[tid] ?? 0) + 1;
      const inputZip = cliFlag(args, "--input-zip");
      if (tid === "tax" && rejectTax) {
        return outcomeReport({
          inputZip,
          ...pinalMeta(tid, env),
          outcome: "rejected",
          reason: "NO_HOUSE_NUMBER",
        });
      }
      const raw = await readFile(inputZip, "utf8");
      await writeFile(cliFlag(args, "--output-zip"), `tx:${tid}:${raw}`);
      return fakeTransformReport(pinalMeta(tid, env));
    }
    if (args[0] === "validate") return validateOk();
    return pubCli(args, timeout, env);
  };

  const { c, h } = await setupSharedNode(
    root,
    "pinal",
    { ...pinalConfig(listPath, 1), publish: HOURLY_LIVE },
    cli,
    undefined,
    atlasMock.atlas,
  );

  await h.invoke("HarvestFleet", "studio", "reconcile");
  const pinnedPlan = await h.invoke<CountyPlan>(
    "HarvestFleet",
    "studio",
    "plan",
    "pinal",
  );
  assert.ok(pinnedPlan);
  h.sent.length = 0;

  await advanceSource(h, c, pinnedPlan, "assessor");
  await drainAll(h);

  assert.equal(fetches, 1);
  assert.deepEqual(attempts, { county: 1, tax: 1, sales_history: 1 });

  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
  const archiveId = (await listWork(h, dsKey, "tax", ["rejected"])).items[0]
    ?.archiveId;
  assert.ok(archiveId);

  const before = await archiveStatus(h, archiveId);
  assert.equal(before.cleanupEligible, false);
  assert.deepEqual(before.retainedBy, [
    transformConsumerId("parcel_detail", "tax"),
  ]);
  assert.equal(await outputsCount(h, "04021", "Tax", COMMIT_A), 0);

  // Operator fixes issue and explicitly requests targeted reprocess of the retained archive.
  rejectTax = false;
  const taxKey = transformWorkerKey("04021", "parcel_detail", "tax", COMMIT_A);
  const res = await h.invoke<TransformReprocessResult>(
    "TransformWorker",
    taxKey,
    "reprocess",
    {
      requestId: "op-tax-1",
      county: "pinal",
      owner: "studio",
      generation: 1,
      configCommit: COMMIT_A,
      archiveId,
      expectedStatus: "rejected",
      expectedReason: "NO_HOUSE_NUMBER",
    },
  );
  assert.equal(res.outcome, "reprocessed");
  assert.equal(res.duplicate, false);
  assert.equal(res.requestId, "op-tax-1");
  assert.equal(res.archiveId, archiveId);
  assert.equal(res.previousStatus, "rejected");
  assert.equal(res.previousReason, "NO_HOUSE_NUMBER");
  assert.equal(res.status, "ready");
  assert.equal(res.branchResumed, false);
  assert.equal(res.branchPaused, false);
  assert.equal(res.woken, true);

  await drainAll(h);

  // Only tax re-ran; no refetch and no repeating sibling transforms.
  assert.equal(fetches, 1);
  assert.deepEqual(attempts, { county: 1, tax: 2, sales_history: 1 });
  assert.equal(await outputsCount(h, "04021", "Tax", COMMIT_A), 1);
  assert.equal(await outputsCount(h, "04021", "County", COMMIT_A), 1);
  assert.equal(await outputsCount(h, "04021", "Sales History", COMMIT_A), 1);

  const ds = await trackerStatus(h, dsKey);
  assert.equal(ds.counts.transforms.tax.rejected, 0);
  assert.equal(ds.counts.transforms.tax.completed, 1);

  const after = await archiveStatus(h, archiveId);
  assert.equal(after.cleanupEligible, true);
  assert.equal(after.cleanup.phase, "deleted");
  const taxConsumer =
    after.consumers[transformConsumerId("parcel_detail", "tax")];
  assert.equal(taxConsumer.status, "completed");
  assert.equal(taxConsumer.attempts, 2);
  assert.equal(taxConsumer.reprocessCount, 1);
  assert.equal(taxConsumer.lastReprocessId, "op-tax-1");

  const tw = await workerStatus(h, "04021", "parcel_detail", "tax");
  assert.equal(tw?.lastReprocess?.requestId, "op-tax-1");
  assert.equal(tw?.lastReprocess?.archiveId, archiveId);
  assert.equal(tw?.lastReprocess?.fromStatus, "rejected");
  assert.equal(tw?.lastReprocess?.fromReason, "NO_HOUSE_NUMBER");
});

test("reprocessing a RETRY_EXHAUSTED quarantined record grants a fresh 3-attempt unknown-error budget", async (t) => {
  const root = await tmpRoot(t, "reprocess-budget-");
  const listPath = join(root, "pinal.csv");
  await writeFile(listPath, "parcel_id\nP-FLAKY\n");

  const plan = pinalPlan(COMMIT_A);
  let taxCalls = 0;
  // First 3 attempts fail -> RETRY_EXHAUSTED. After reprocess: attempts 4 & 5 fail
  // (still within new budget of 3!), attempt 6 succeeds!
  const { cli: pubCli } = fakePublishCli(pinalPlanReport(plan));

  const cli: Cli = async (args, timeout, env) => {
    if (args[0] === "prepare" && args[1] === "fetch")
      return handleFakeFetch(args, (row) => row);
    if (args[0] === "transform") {
      const tid = cliFlag(args, "--transform");
      const inputZip = cliFlag(args, "--input-zip");
      if (tid === "tax") {
        taxCalls++;
        if (taxCalls <= 5)
          return {
            ok: false as const,
            report: { error: "crash-" + taxCalls },
          };
      }
      const raw = await readFile(inputZip, "utf8");
      await writeFile(cliFlag(args, "--output-zip"), `tx:${tid}:${raw}`);
      return fakeTransformReport(pinalMeta(tid, env));
    }
    if (args[0] === "validate") return validateOk();
    return pubCli(args, timeout, env);
  };

  const { c, h } = await setupSharedNode(
    root,
    "pinal",
    { ...pinalConfig(listPath, 1), retryMs: 1000 },
    cli,
  );
  await h.invoke("HarvestFleet", "studio", "reconcile");
  const pinnedPlan = await h.invoke<CountyPlan>(
    "HarvestFleet",
    "studio",
    "plan",
    "pinal",
  );
  assert.ok(pinnedPlan);
  h.sent.length = 0;

  await advanceSource(h, c, pinnedPlan, "assessor");
  await drainAll(h);
  // 2 more delayed retries to exhaust the initial 3-attempt budget.
  for (let i = 0; i < 2; i++) {
    h.advanceClock(10_000);
    await drainAll(h, { includeDelayed: true, maxSteps: 1 });
    await drainAll(h);
  }
  assert.equal(taxCalls, 3);

  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
  const archiveId = (await listWork(h, dsKey, "tax", ["rejected"])).items[0]
    ?.archiveId;
  assert.ok(archiveId);

  const quarantined = await archiveStatus(h, archiveId);
  const cBefore =
    quarantined.consumers[transformConsumerId("parcel_detail", "tax")];
  assert.equal(cBefore.status, "rejected");
  assert.equal(cBefore.reason, "RETRY_EXHAUSTED");
  assert.equal(cBefore.unknownAttempts, 3);

  // Operator reprocesses the quarantined record.
  const taxKey = transformWorkerKey("04021", "parcel_detail", "tax", COMMIT_A);
  await h.invoke<TransformReprocessResult>(
    "TransformWorker",
    taxKey,
    "reprocess",
    {
      requestId: "op-budget-1",
      county: "pinal",
      owner: "studio",
      generation: 1,
      configCommit: COMMIT_A,
      archiveId,
      expectedStatus: "rejected",
      expectedReason: "RETRY_EXHAUSTED",
    },
  );

  // Attempt 1 of fresh budget (total call 4) fails -> stays "failed" (NOT immediately rejected!).
  await drainAll(h);
  assert.equal(taxCalls, 4);
  const after4 = await archiveStatus(h, archiveId);
  assert.equal(
    after4.consumers[transformConsumerId("parcel_detail", "tax")].status,
    "failed",
  );
  assert.equal(
    after4.consumers[transformConsumerId("parcel_detail", "tax")]
      .unknownAttempts,
    1,
  );

  // Attempt 2 of fresh budget (total call 5) fails -> still "failed" (unknownAttempts=2 < 3).
  h.advanceClock(10_000);
  await drainAll(h, { includeDelayed: true, maxSteps: 1 });
  await drainAll(h);
  assert.equal(taxCalls, 5);
  const after5 = await archiveStatus(h, archiveId);
  assert.equal(
    after5.consumers[transformConsumerId("parcel_detail", "tax")].status,
    "failed",
  );
  assert.equal(
    after5.consumers[transformConsumerId("parcel_detail", "tax")]
      .unknownAttempts,
    2,
  );

  // Attempt 3 of fresh budget (total call 6) succeeds -> completed & cleaned up!
  h.advanceClock(10_000);
  await drainAll(h, { includeDelayed: true, maxSteps: 1 });
  await drainAll(h);
  assert.equal(taxCalls, 6);

  const after6 = await archiveStatus(h, archiveId);
  assert.equal(
    after6.consumers[transformConsumerId("parcel_detail", "tax")].status,
    "completed",
  );
  assert.equal(after6.cleanup.phase, "deleted");
  assert.equal(await outputsCount(h, "04021", "Tax", COMMIT_A), 1);
});

test("blocked branch pause is cleared only when last blocked record is reprocessed, never by targeting a rejected record", async (t) => {
  const root = await tmpRoot(t, "reprocess-block-");
  const listPath = join(root, "pinal.csv");
  await writeFile(listPath, "parcel_id\nP-REJ\nP-BLK\nP-OK\n");

  const plan = pinalPlan(COMMIT_A);
  let blockTax = true;
  let rejectFirst = true;
  let fetches = 0;
  const attempts: Record<string, number> = {
    county: 0,
    tax: 0,
    sales_history: 0,
  };
  const { cli: pubCli } = fakePublishCli(pinalPlanReport(plan));

  const cli: Cli = async (args, timeout, env) => {
    if (args[0] === "prepare" && args[1] === "fetch") {
      fetches++;
      return handleFakeFetch(args, (row) => row);
    }
    if (args[0] === "transform") {
      const tid = cliFlag(args, "--transform");
      attempts[tid] = (attempts[tid] ?? 0) + 1;
      const inputZip = cliFlag(args, "--input-zip");
      const raw = await readFile(inputZip, "utf8");
      if (tid === "tax") {
        if (raw.includes("P-REJ") && rejectFirst) {
          return outcomeReport({
            inputZip,
            ...pinalMeta(tid, env),
            outcome: "rejected",
            reason: "NO_HOUSE_NUMBER",
          });
        }
        if (raw.includes("P-BLK") && blockTax) {
          return outcomeReport({
            inputZip,
            ...pinalMeta(tid, env),
            outcome: "blocked",
            reason: "INCOMPATIBLE_HANDLER",
          });
        }
      }
      await writeFile(cliFlag(args, "--output-zip"), `tx:${tid}:${raw}`);
      return fakeTransformReport(pinalMeta(tid, env));
    }
    if (args[0] === "validate") return validateOk();
    return pubCli(args, timeout, env);
  };

  const { c, h } = await setupSharedNode(
    root,
    "pinal",
    pinalConfig(listPath, 10),
    cli,
  );
  await h.invoke("HarvestFleet", "studio", "reconcile");
  const pinnedPlan = await h.invoke<CountyPlan>(
    "HarvestFleet",
    "studio",
    "plan",
    "pinal",
  );
  assert.ok(pinnedPlan);
  h.sent.length = 0;

  await advanceSource(h, c, pinnedPlan, "assessor");
  await drainAll(h);

  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
  const rejId = (await listWork(h, dsKey, "tax", ["rejected"])).items[0]
    ?.archiveId;
  const blkId = (await listWork(h, dsKey, "tax", ["blocked"])).items[0]
    ?.archiveId;
  assert.ok(rejId && blkId);

  // Siblings completed all 3 records; tax paused on P-BLK leaving P-OK ready.
  const dsBefore = await trackerStatus(h, dsKey);
  assert.equal(dsBefore.counts.transforms.county.completed, 3);
  assert.equal(dsBefore.counts.transforms.sales_history.completed, 3);
  assert.equal(dsBefore.counts.transforms.tax.rejected, 1);
  assert.equal(dsBefore.counts.transforms.tax.blocked, 1);
  assert.equal(dsBefore.counts.transforms.tax.ready, 1);
  assert.equal(attempts.tax, 2);

  // 1. Reprocessing P-REJ while P-BLK is still blocked MUST NOT clear branch pause or wake!
  rejectFirst = false;
  const taxKey = transformWorkerKey("04021", "parcel_detail", "tax", COMMIT_A);
  const rejRes = await h.invoke<TransformReprocessResult>(
    "TransformWorker",
    taxKey,
    "reprocess",
    {
      requestId: "op-rej-while-blocked",
      county: "pinal",
      owner: "studio",
      generation: 1,
      configCommit: COMMIT_A,
      archiveId: rejId,
      expectedStatus: "rejected",
    },
  );
  assert.equal(rejRes.branchResumed, false);
  assert.equal(rejRes.branchPaused, true);
  assert.equal(rejRes.woken, false);
  await drainAll(h);
  // Still paused: tax did NOT run P-REJ or P-OK yet!
  assert.equal(attempts.tax, 2);
  const twStillBlocked = await workerStatus(h, "04021", "parcel_detail", "tax");
  assert.equal(twStillBlocked?.blocked?.archiveId, blkId);
  assert.equal(twStillBlocked?.blocked?.reason, "INCOMPATIBLE_HANDLER");

  // 2. Now operator fixes the handler and explicitly resumes P-BLK.
  blockTax = false;
  const blkRes = await h.invoke<TransformReprocessResult>(
    "TransformWorker",
    taxKey,
    "reprocess",
    {
      requestId: "op-resume-blk",
      county: "pinal",
      owner: "studio",
      generation: 1,
      configCommit: COMMIT_A,
      archiveId: blkId,
      expectedStatus: "blocked",
      expectedReason: "INCOMPATIBLE_HANDLER",
    },
  );
  assert.equal(blkRes.branchResumed, true);
  assert.equal(blkRes.branchPaused, false);
  assert.equal(blkRes.woken, true);
  await drainAll(h);

  // All 3 tax records (P-REJ, P-BLK, P-OK) now complete; no refetch; siblings untouched!
  assert.equal(fetches, 3);
  assert.equal(attempts.county, 3);
  assert.equal(attempts.sales_history, 3);
  assert.equal(attempts.tax, 5);
  const dsAfter = await trackerStatus(h, dsKey);
  assert.equal(dsAfter.counts.transforms.tax.completed, 3);
  assert.equal(dsAfter.counts.transforms.tax.blocked, 0);
  assert.equal(dsAfter.counts.transforms.tax.rejected, 0);
  assert.equal(await outputsCount(h, "04021", "Tax", COMMIT_A), 3);

  const twAfter = await workerStatus(h, "04021", "parcel_detail", "tax");
  assert.equal(twAfter?.blocked, undefined);
  assert.equal(twAfter?.lastError, undefined);
});

test("multi-blocked branch keeps branch pause active and points to remaining blocked archive until all blocked records are cleared", async (t) => {
  const root = await tmpRoot(t, "reprocess-multiblk-");
  const listPath = join(root, "pinal.csv");
  await writeFile(listPath, "parcel_id\nP-1\nP-2\n");

  const plan = pinalPlan(COMMIT_A);
  let blockTax = true;
  const { cli: pubCli } = fakePublishCli(pinalPlanReport(plan));

  const cli: Cli = async (args, timeout, env) => {
    if (args[0] === "prepare" && args[1] === "fetch")
      return handleFakeFetch(args, (row) => row);
    if (args[0] === "transform") {
      const tid = cliFlag(args, "--transform");
      const inputZip = cliFlag(args, "--input-zip");
      if (tid === "tax" && blockTax) {
        return outcomeReport({
          inputZip,
          ...pinalMeta(tid, env),
          outcome: "blocked",
          reason: "INCOMPATIBLE_HANDLER",
        });
      }
      const raw = await readFile(inputZip, "utf8");
      await writeFile(cliFlag(args, "--output-zip"), `tx:${tid}:${raw}`);
      return fakeTransformReport(pinalMeta(tid, env));
    }
    if (args[0] === "validate") return validateOk();
    return pubCli(args, timeout, env);
  };

  const { c, h } = await setupSharedNode(
    root,
    "pinal",
    pinalConfig(listPath, 10),
    cli,
  );
  await h.invoke("HarvestFleet", "studio", "reconcile");
  const pinnedPlan = await h.invoke<CountyPlan>(
    "HarvestFleet",
    "studio",
    "plan",
    "pinal",
  );
  assert.ok(pinnedPlan);
  h.sent.length = 0;

  await advanceSource(h, c, pinnedPlan, "assessor");
  await drainAll(h);

  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
  const work = await listWork(h, dsKey, "tax");
  const id0 = work.items[0].archiveId;
  const id1 = work.items[1].archiveId;
  assert.equal(work.items[0].status, "blocked");
  assert.equal(work.items[1].status, "ready");

  // Simulate a second blocked record (e.g., from legacy/partial state) on the same branch.
  await h.invoke("DatasetTracker", dsKey, "setTransformStatus", {
    archiveId: id1,
    transformId: "tax",
    status: "blocked",
    reason: "SCHEMA_DRIFT",
  });
  const dsTwo = await trackerStatus(h, dsKey);
  assert.equal(dsTwo.counts.transforms.tax.blocked, 2);

  blockTax = false;
  const taxKey = transformWorkerKey("04021", "parcel_detail", "tax", COMMIT_A);
  // Clearing id0 leaves id1 blocked -> pause MUST stay active and point to id1!
  const r1 = await h.invoke<TransformReprocessResult>(
    "TransformWorker",
    taxKey,
    "reprocess",
    {
      requestId: "op-mb-1",
      county: "pinal",
      owner: "studio",
      generation: 1,
      configCommit: COMMIT_A,
      archiveId: id0,
      expectedStatus: "blocked",
    },
  );
  assert.equal(r1.branchResumed, false);
  assert.equal(r1.branchPaused, true);
  assert.equal(r1.woken, false);
  const twMid = await workerStatus(h, "04021", "parcel_detail", "tax");
  assert.equal(twMid?.blocked?.archiveId, id1);
  assert.equal(twMid?.blocked?.reason, "SCHEMA_DRIFT");

  // Clearing id1 drops blocked count to 0 -> branch resumes and processes BOTH id0 and id1!
  const r2 = await h.invoke<TransformReprocessResult>(
    "TransformWorker",
    taxKey,
    "reprocess",
    {
      requestId: "op-mb-2",
      county: "pinal",
      owner: "studio",
      generation: 1,
      configCommit: COMMIT_A,
      archiveId: id1,
      expectedStatus: "blocked",
      expectedReason: "SCHEMA_DRIFT",
    },
  );
  assert.equal(r2.branchResumed, true);
  assert.equal(r2.branchPaused, false);
  assert.equal(r2.woken, true);

  await drainAll(h);
  const dsDone = await trackerStatus(h, dsKey);
  assert.equal(dsDone.counts.transforms.tax.completed, 2);
  assert.equal(dsDone.counts.transforms.tax.blocked, 0);
});

test("reprocess is idempotent for delayed duplicates including repeat rejection and repeat block, and fails closed on conflicting requestId", async (t) => {
  const root = await tmpRoot(t, "reprocess-idempotent-");
  const listPath = join(root, "pinal.csv");
  await writeFile(listPath, "parcel_id\nP-REPEAT\n");

  const plan = pinalPlan(COMMIT_A);
  let taxMode: "reject" | "block" | "ok" = "reject";
  let taxCalls = 0;
  const { cli: pubCli } = fakePublishCli(pinalPlanReport(plan));

  const cli: Cli = async (args, timeout, env) => {
    if (args[0] === "prepare" && args[1] === "fetch")
      return handleFakeFetch(args, (row) => row);
    if (args[0] === "transform") {
      const tid = cliFlag(args, "--transform");
      const inputZip = cliFlag(args, "--input-zip");
      if (tid === "tax") {
        taxCalls++;
        if (taxMode === "reject")
          return outcomeReport({
            inputZip,
            ...pinalMeta(tid, env),
            outcome: "rejected",
            reason: "NO_HOUSE_NUMBER",
          });
        if (taxMode === "block")
          return outcomeReport({
            inputZip,
            ...pinalMeta(tid, env),
            outcome: "blocked",
            reason: "INCOMPATIBLE_HANDLER",
          });
      }
      const raw = await readFile(inputZip, "utf8");
      await writeFile(cliFlag(args, "--output-zip"), `tx:${tid}:${raw}`);
      return fakeTransformReport(pinalMeta(tid, env));
    }
    if (args[0] === "validate") return validateOk();
    return pubCli(args, timeout, env);
  };

  const { c, h } = await setupSharedNode(
    root,
    "pinal",
    pinalConfig(listPath, 1),
    cli,
  );
  await h.invoke("HarvestFleet", "studio", "reconcile");
  const pinnedPlan = await h.invoke<CountyPlan>(
    "HarvestFleet",
    "studio",
    "plan",
    "pinal",
  );
  assert.ok(pinnedPlan);
  h.sent.length = 0;

  await advanceSource(h, c, pinnedPlan, "assessor");
  await drainAll(h);
  assert.equal(taxCalls, 1);

  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
  const archiveId = (await listWork(h, dsKey, "tax", ["rejected"])).items[0]
    ?.archiveId;
  assert.ok(archiveId);
  const taxKey = transformWorkerKey("04021", "parcel_detail", "tax", COMMIT_A);

  const req1 = {
    requestId: "op-dup-1",
    county: "pinal",
    owner: "studio",
    generation: 1,
    configCommit: COMMIT_A,
    archiveId,
    expectedStatus: "rejected" as const,
    expectedReason: "NO_HOUSE_NUMBER",
  };
  const first = await h.invoke<TransformReprocessResult>(
    "TransformWorker",
    taxKey,
    "reprocess",
    req1,
  );
  assert.equal(first.duplicate, false);
  // While already "ready", a DIFFERENT requestId fails closed (412)!
  await assert.rejects(
    h.invoke("TransformWorker", taxKey, "reprocess", {
      ...req1,
      requestId: "op-dup-different",
    }),
    (err: { code?: number; message?: string }) =>
      err.code === 412 && /is ready, expected rejected/.test(err.message ?? ""),
  );

  // Run wake -> still rejects (REPEAT REJECTION)!
  await drainAll(h);
  assert.equal(taxCalls, 2);
  assert.equal(
    (await archiveStatus(h, archiveId)).consumers[
      transformConsumerId("parcel_detail", "tax")
    ].status,
    "rejected",
  );

  // Delayed duplicate of req1 AFTER repeat rejection MUST NOT re-run or mutate!
  h.sent.length = 0;
  const dupAfterRepeatReject = await h.invoke<TransformReprocessResult>(
    "TransformWorker",
    taxKey,
    "reprocess",
    req1,
  );
  assert.equal(dupAfterRepeatReject.duplicate, true);
  assert.equal(dupAfterRepeatReject.requestId, "op-dup-1");
  assert.equal(h.sent.length, 0);
  assert.equal(taxCalls, 2);

  // Conflicting reuse of the same requestId with different params fails closed (409)!
  await assert.rejects(
    h.invoke("TransformWorker", taxKey, "reprocess", {
      ...req1,
      expectedReason: "VALIDATION_FAILED",
    }),
    (err: { code?: number; message?: string }) =>
      err.code === 409 && /Conflicting reuse/.test(err.message ?? ""),
  );

  // Now switch handler to block, send a NEW requestId op-dup-2 -> runs and blocks!
  taxMode = "block";
  const second = await h.invoke<TransformReprocessResult>(
    "TransformWorker",
    taxKey,
    "reprocess",
    { ...req1, requestId: "op-dup-2" },
  );
  assert.equal(second.duplicate, false);
  await drainAll(h);
  assert.equal(taxCalls, 3);
  assert.equal(
    (await workerStatus(h, "04021", "parcel_detail", "tax"))?.blocked?.reason,
    "INCOMPATIBLE_HANDLER",
  );

  // Very delayed duplicate of op-dup-1 AFTER op-dup-2 ran STILL returns duplicate without touching blocked state!
  const veryLateDup = await h.invoke<TransformReprocessResult>(
    "TransformWorker",
    taxKey,
    "reprocess",
    req1,
  );
  assert.equal(veryLateDup.duplicate, true);
  assert.equal(
    (await workerStatus(h, "04021", "parcel_detail", "tax"))?.blocked?.reason,
    "INCOMPATIBLE_HANDLER",
  );

  // Reprocess the blocked record with op-dup-3, let it REPEAT BLOCK, then replay op-dup-3!
  const req3 = {
    requestId: "op-dup-3",
    county: "pinal",
    owner: "studio",
    generation: 1,
    configCommit: COMMIT_A,
    archiveId,
    expectedStatus: "blocked" as const,
    expectedReason: "INCOMPATIBLE_HANDLER",
  };
  const third = await h.invoke<TransformReprocessResult>(
    "TransformWorker",
    taxKey,
    "reprocess",
    req3,
  );
  assert.equal(third.branchResumed, true);
  await drainAll(h);
  assert.equal(taxCalls, 4);
  assert.equal(
    (await workerStatus(h, "04021", "parcel_detail", "tax"))?.blocked?.reason,
    "INCOMPATIBLE_HANDLER",
  );

  // Delayed duplicate of op-dup-3 after repeat block MUST NOT clear state.blocked or wake!
  h.sent.length = 0;
  const dupAfterRepeatBlock = await h.invoke<TransformReprocessResult>(
    "TransformWorker",
    taxKey,
    "reprocess",
    req3,
  );
  assert.equal(dupAfterRepeatBlock.duplicate, true);
  assert.equal(h.sent.length, 0);
  assert.equal(
    (await workerStatus(h, "04021", "parcel_detail", "tax"))?.blocked?.reason,
    "INCOMPATIBLE_HANDLER",
  );
  assert.equal(taxCalls, 4);

  // Finally recover with op-dup-4 -> completes!
  taxMode = "ok";
  await h.invoke<TransformReprocessResult>(
    "TransformWorker",
    taxKey,
    "reprocess",
    { ...req3, requestId: "op-dup-4" },
  );
  await drainAll(h);
  assert.equal(taxCalls, 5);
  assert.equal(await outputsCount(h, "04021", "Tax", COMMIT_A), 1);
});

test("immediate wake and rewind recover rejected record under full retry overflow and blocked-after-scanOffset orphan cases", async (t) => {
  // Part A: 52 records -> 50 fill tracked retries, 1 triggers retryOverflow, 1 is rejected.
  // Reprocessing the rejected record at index 51 must wake & complete IMMEDIATELY without
  // advancing the clock past future retry/overflow backoff.
  const root = await tmpRoot(t, "reprocess-overflow-");
  const listPath = join(root, "pinal.csv");
  const rows = Array.from(
    { length: 52 },
    (_, i) => `P-${String(i).padStart(2, "0")}`,
  );
  await writeFile(listPath, ["parcel_id", ...rows].join("\n") + "\n");

  const plan = {
    ...pinalPlan(COMMIT_A),
    dataGroups: ["Tax"],
    transforms: { tax: { dataset: "parcel_detail" } },
    publications: { Tax: ["tax"] },
  };
  let rejectLast = true;
  const callsByParcel = new Map<string, number>();
  const { cli: pubCli } = fakePublishCli(pinalPlanReport(plan));

  const cli: Cli = async (args, timeout, env) => {
    if (args[0] === "prepare" && args[1] === "fetch")
      return handleFakeFetch(args, (row) => row);
    if (args[0] === "transform") {
      const tid = cliFlag(args, "--transform");
      const inputZip = cliFlag(args, "--input-zip");
      const raw = await readFile(inputZip, "utf8");
      const match = /P-\d{2}/.exec(raw)?.[0] ?? "unknown";
      callsByParcel.set(match, (callsByParcel.get(match) ?? 0) + 1);
      if (match === "P-51") {
        if (rejectLast)
          return outcomeReport({
            inputZip,
            ...pinalMeta(tid, env),
            outcome: "rejected",
            reason: "NO_HOUSE_NUMBER",
          });
        await writeFile(cliFlag(args, "--output-zip"), `tx:${tid}:${raw}`);
        return fakeTransformReport(pinalMeta(tid, env));
      }
      return outcomeReport({
        inputZip,
        ...pinalMeta(tid, env),
        outcome: "retryable",
        reason: "TEMPORARY_UNAVAILABLE",
      });
    }
    if (args[0] === "validate") return validateOk();
    return pubCli(args, timeout, env);
  };

  const { c, h } = await setupSharedNode(
    root,
    "pinal",
    {
      retryMs: 60_000,
      state: "AZ",
      hosts: ["assessor.pinal.example.org"],
      dataGroups: ["Tax"],
      sources: {
        assessor: {
          list: listPath,
          batchSize: 100,
          pacing: { minGapMs: 100, concurrency: 1 },
        },
      },
    },
    cli,
  );
  await h.invoke("HarvestFleet", "studio", "reconcile");
  const pinnedPlan = await h.invoke<CountyPlan>(
    "HarvestFleet",
    "studio",
    "plan",
    "pinal",
  );
  assert.ok(pinnedPlan);
  h.sent.length = 0;

  await advanceSource(h, c, pinnedPlan, "assessor");
  await drainAll(h, { maxSteps: 200 });

  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
  const twBefore = await workerStatus(h, "04021", "parcel_detail", "tax");
  assert.equal(twBefore?.pendingRetries, 50);
  assert.ok(twBefore?.nextRetryAt);

  const rejectedItems = (
    await h.invoke<TransformWorkPage>(
      "DatasetTracker",
      dsKey,
      "listTransformWork",
      {
        transformId: "tax",
        statuses: ["rejected"],
        offset: 0,
        limit: 100,
      },
    )
  ).items;
  assert.equal(rejectedItems.length, 1);
  const targetId = rejectedItems[0].archiveId;
  assert.equal(rejectedItems[0].index, 51);
  assert.equal(callsByParcel.get("P-51"), 1);

  // Without advancing the clock (all 50 tracked retries + overflowDue are 60s in the future):
  rejectLast = false;
  const taxKey = transformWorkerKey("04021", "parcel_detail", "tax", COMMIT_A);
  const res = await h.invoke<TransformReprocessResult>(
    "TransformWorker",
    taxKey,
    "reprocess",
    {
      requestId: "op-overflow-1",
      county: "pinal",
      owner: "studio",
      generation: 1,
      configCommit: COMMIT_A,
      archiveId: targetId,
      expectedStatus: "rejected",
    },
  );
  assert.equal(res.woken, true);

  // Drain ONLY immediate (non-delayed) messages!
  await drainAll(h, { maxSteps: 50 });
  assert.equal(callsByParcel.get("P-51"), 2);
  assert.equal(callsByParcel.get("P-00"), 1); // future retries did NOT fire early
  assert.equal(await outputsCount(h, "04021", "Tax", COMMIT_A), 1);
  const dsAfter = await trackerStatus(h, dsKey);
  assert.equal(dsAfter.counts.transforms.tax.completed, 1);
  assert.equal(dsAfter.counts.transforms.tax.rejected, 0);

  // Part B: Record at index 0 fails retryably, scanOffset advances past index 1 (to 2),
  // then index 0 retries and returns blocked (now behind scanOffset & removed from retries!).
  // Operator resume must rewind scanOffset and immediately recover index 0.
  const rootB = await tmpRoot(t, "reprocess-orphan-");
  const listB = join(rootB, "pinal.csv");
  await writeFile(listB, "parcel_id\nP-0\nP-1\n");
  let p0Attempt = 0;
  const cliB: Cli = async (args, timeout, env) => {
    if (args[0] === "prepare" && args[1] === "fetch")
      return handleFakeFetch(args, (row) => row);
    if (args[0] === "transform") {
      const tid = cliFlag(args, "--transform");
      const inputZip = cliFlag(args, "--input-zip");
      const raw = await readFile(inputZip, "utf8");
      if (raw.includes("P-0")) {
        p0Attempt++;
        if (p0Attempt === 1)
          return outcomeReport({
            inputZip,
            ...pinalMeta(tid, env),
            outcome: "retryable",
            reason: "TEMPORARY_UNAVAILABLE",
          });
        if (p0Attempt === 2)
          return outcomeReport({
            inputZip,
            ...pinalMeta(tid, env),
            outcome: "blocked",
            reason: "INCOMPATIBLE_HANDLER",
          });
      }
      await writeFile(cliFlag(args, "--output-zip"), `tx:${tid}:${raw}`);
      return fakeTransformReport(pinalMeta(tid, env));
    }
    if (args[0] === "validate") return validateOk();
    return pubCli(args, timeout, env);
  };
  const { c: cB, h: hB } = await setupSharedNode(
    rootB,
    "pinal",
    {
      retryMs: 1000,
      state: "AZ",
      hosts: ["assessor.pinal.example.org"],
      dataGroups: ["Tax"],
      sources: {
        assessor: {
          list: listB,
          batchSize: 10,
          pacing: { minGapMs: 100, concurrency: 1 },
        },
      },
    },
    cliB,
  );
  await hB.invoke("HarvestFleet", "studio", "reconcile");
  const planB = await hB.invoke<CountyPlan>(
    "HarvestFleet",
    "studio",
    "plan",
    "pinal",
  );
  assert.ok(planB);
  hB.sent.length = 0;

  await advanceSource(hB, cB, planB, "assessor");
  await drainAll(hB);
  // P-1 completed, scanOffset is now 2, P-0 is in retries.
  assert.equal(p0Attempt, 1);
  // Advance clock so P-0 retries and hits block (while scanOffset is already 2!).
  hB.advanceClock(5000);
  await drainAll(hB, { includeDelayed: true, maxSteps: 1 });
  await drainAll(hB);
  assert.equal(p0Attempt, 2);

  const p0Id = (await listWork(hB, dsKey, "tax", ["blocked"])).items[0]
    ?.archiveId;
  assert.ok(p0Id);
  const resB = await hB.invoke<TransformReprocessResult>(
    "TransformWorker",
    taxKey,
    "reprocess",
    {
      requestId: "op-rewind-0",
      county: "pinal",
      owner: "studio",
      generation: 1,
      configCommit: COMMIT_A,
      archiveId: p0Id,
      expectedStatus: "blocked",
    },
  );
  assert.equal(resB.branchResumed, true);
  assert.equal(resB.woken, true);
  await drainAll(hB);
  assert.equal(p0Attempt, 3);
  assert.equal(await outputsCount(hB, "04021", "Tax", COMMIT_A), 2);

  // Part C: Crash-orphan TransformWorker (state === null while archive is blocked in DatasetTracker).
  const rootC = await tmpRoot(t, "reprocess-nullstate-");
  const listC = join(rootC, "pinal.csv");
  await writeFile(listC, "parcel_id\nP-ORPHAN\n");
  const { c: cC, h: hC } = await setupSharedNode(
    rootC,
    "pinal",
    {
      retryMs: 1000,
      state: "AZ",
      hosts: ["assessor.pinal.example.org"],
      dataGroups: ["Tax"],
      sources: {
        assessor: {
          list: listC,
          batchSize: 10,
          pacing: { minGapMs: 100, concurrency: 1 },
        },
      },
    },
    cliB,
  );
  await hC.invoke("HarvestFleet", "studio", "reconcile");
  const planC = await hC.invoke<CountyPlan>(
    "HarvestFleet",
    "studio",
    "plan",
    "pinal",
  );
  assert.ok(planC);
  hC.sent.length = 0;
  await advanceSource(hC, cC, planC, "assessor");
  hC.sent.length = 0; // Drop initial wake so TransformWorker state remains null!
  const orphanId = (await listWork(hC, dsKey, "tax")).items[0].archiveId;
  await hC.invoke("DatasetTracker", dsKey, "setTransformStatus", {
    archiveId: orphanId,
    transformId: "tax",
    status: "blocked",
    reason: "INCOMPATIBLE_HANDLER",
  });
  assert.equal(await workerStatus(hC, "04021", "parcel_detail", "tax"), null);

  const resC = await hC.invoke<TransformReprocessResult>(
    "TransformWorker",
    taxKey,
    "reprocess",
    {
      requestId: "op-orphan-null",
      county: "pinal",
      owner: "studio",
      generation: 1,
      configCommit: COMMIT_A,
      archiveId: orphanId,
      expectedStatus: "blocked",
    },
  );
  assert.equal(resC.branchResumed, true);
  assert.equal(resC.woken, true);
  await drainAll(hC);
  assert.equal(await outputsCount(hC, "04021", "Tax", COMMIT_A), 1);
});

test("reprocess refuses skipped, completed, ready, running, failed, claimed/deleted inputs, validated slot outputs, and malformed requests", async (t) => {
  const root = await tmpRoot(t, "reprocess-precond-");
  const listPath = join(root, "pinal.csv");
  await writeFile(listPath, "parcel_id\nP-SKIP\nP-OK\nP-FAIL\nP-REJ\n");

  const plan = pinalPlan(COMMIT_A);
  const { cli: pubCli } = fakePublishCli(pinalPlanReport(plan));
  const cli: Cli = async (args, timeout, env) => {
    if (args[0] === "prepare" && args[1] === "fetch")
      return handleFakeFetch(args, (row) => row);
    if (args[0] === "transform") {
      const tid = cliFlag(args, "--transform");
      const inputZip = cliFlag(args, "--input-zip");
      const raw = await readFile(inputZip, "utf8");
      if (tid === "sales_history" && raw.includes("P-SKIP"))
        return outcomeReport({
          inputZip,
          ...pinalMeta(tid, env),
          outcome: "skipped",
          reason: "NO_QUALIFYING_SALE",
        });
      if (tid === "sales_history" && raw.includes("P-FAIL"))
        return outcomeReport({
          inputZip,
          ...pinalMeta(tid, env),
          outcome: "retryable",
          reason: "TEMPORARY_UNAVAILABLE",
        });
      if (tid === "sales_history" && raw.includes("P-REJ"))
        return outcomeReport({
          inputZip,
          ...pinalMeta(tid, env),
          outcome: "rejected",
          reason: "NO_HOUSE_NUMBER",
        });
      await writeFile(cliFlag(args, "--output-zip"), `tx:${tid}:${raw}`);
      return fakeTransformReport(pinalMeta(tid, env));
    }
    if (args[0] === "validate") return validateOk();
    return pubCli(args, timeout, env);
  };

  const { c, h } = await setupSharedNode(
    root,
    "pinal",
    pinalConfig(listPath, 10),
    cli,
  );
  await h.invoke("HarvestFleet", "studio", "reconcile");
  const pinnedPlan = await h.invoke<CountyPlan>(
    "HarvestFleet",
    "studio",
    "plan",
    "pinal",
  );
  assert.ok(pinnedPlan);
  h.sent.length = 0;

  await advanceSource(h, c, pinnedPlan, "assessor");
  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
  const salesKey = transformWorkerKey(
    "04021",
    "parcel_detail",
    "sales_history",
    COMMIT_A,
  );

  // Before draining, P-OK is "ready" -> reprocess refuses (412)!
  const initialItems = (await listWork(h, dsKey, "sales_history")).items;
  const skipId = initialItems[0].archiveId;
  const okId = initialItems[1].archiveId;
  const failId = initialItems[2].archiveId;
  const rejId = initialItems[3].archiveId;

  const baseReq = (archiveId: string, requestId: string) => ({
    requestId,
    county: "pinal",
    owner: "studio",
    generation: 1,
    configCommit: COMMIT_A,
    archiveId,
    expectedStatus: "rejected" as const,
  });

  await assert.rejects(
    h.invoke(
      "TransformWorker",
      salesKey,
      "reprocess",
      baseReq(okId, "r-ready"),
    ),
    (err: { code?: number }) => err.code === 412,
  );

  // Run only sales_history so P-SKIP is skipped while still retained by siblings.
  await drainSent(
    h,
    (m) => m.to === "TransformWorker" && m.key === salesKey && !m.delayMs,
  );
  assert.equal((await archiveStatus(h, skipId)).cleanup.phase, "retained");
  await assert.rejects(
    h.invoke(
      "TransformWorker",
      salesKey,
      "reprocess",
      baseReq(skipId, "r-skip-retained"),
    ),
    (err: { code?: number; message?: string }) =>
      err.code === 412 &&
      /is skipped, expected rejected/.test(err.message ?? ""),
  );
  await assert.rejects(
    h.invoke("TransformWorker", salesKey, "reprocess", {
      ...baseReq(skipId, "r-skip-status"),
      expectedStatus: "skipped",
    }),
    (err: { code?: number }) => err.code === 400,
  );

  // Drain siblings + cleanup: P-SKIP and P-OK are now deleted!
  await drainAll(h);
  assert.equal((await archiveStatus(h, skipId)).cleanup.phase, "deleted");
  assert.equal((await archiveStatus(h, okId)).cleanup.phase, "deleted");

  // Deleted skipped archive -> 409!
  await assert.rejects(
    h.invoke(
      "TransformWorker",
      salesKey,
      "reprocess",
      baseReq(skipId, "r-skip-del"),
    ),
    (err: { code?: number; message?: string }) =>
      err.code === 409 && /cleanup is deleted/.test(err.message ?? ""),
  );
  // Deleted completed archive -> 409!
  await assert.rejects(
    h.invoke(
      "TransformWorker",
      salesKey,
      "reprocess",
      baseReq(okId, "r-ok-del"),
    ),
    (err: { code?: number }) => err.code === 409,
  );
  // Retrying (failed) archive -> 412!
  await assert.rejects(
    h.invoke(
      "TransformWorker",
      salesKey,
      "reprocess",
      baseReq(failId, "r-fail"),
    ),
    (err: { code?: number; message?: string }) =>
      err.code === 412 &&
      /is failed, expected rejected/.test(err.message ?? ""),
  );
  // Expected reason mismatch on P-REJ -> 412!
  await assert.rejects(
    h.invoke("TransformWorker", salesKey, "reprocess", {
      ...baseReq(rejId, "r-reason"),
      expectedReason: "VALIDATION_FAILED",
    }),
    (err: { code?: number; message?: string }) =>
      err.code === 412 && /NO_HOUSE_NUMBER/.test(err.message ?? ""),
  );
  // Claimed for deletion (cleanup.phase === "deleting") -> 409!
  // Create a second completed archive, claim cleanup without completing it, and verify refusal.
  const arcSkip = await archiveStatus(h, rejId);
  assert.equal(arcSkip.cleanup.phase, "retained");
  // Claim cleanup directly on a newly-eligible archive to test "deleting" refusal:
  const deletingId = sourceArchiveKey({
    fips: "04021",
    configCommit: COMMIT_A,
    sourceId: "assessor",
    runId: "claim-test",
    recordIndex: 1,
  });
  await h.invoke("InputArchive", deletingId, "register", {
    kind: "source",
    configCommit: COMMIT_A,
    county: {
      state: "AZ",
      county: "pinal",
      scriptCounty: "pinal",
      fips: "04021",
    },
    sourceId: "assessor",
    runId: "claim-test",
    recordIndex: 1,
    recordKey: "r-claim",
    archive: {
      kind: "storage",
      location: `artifacts/v1/04021/${COMMIT_A}/sources/assessor/${deletingId}.zip`,
      sha256: sha256("x"),
      bytes: 10,
    },
    consumers: [
      {
        kind: "transform",
        datasetId: "parcel_detail",
        transformId: "sales_history",
        publicationGroup: "Sales History",
      },
    ],
  });
  await h.invoke("InputArchive", deletingId, "setConsumerStatus", {
    consumerId: transformConsumerId("parcel_detail", "sales_history"),
    status: "skipped",
    reason: "NO_QUALIFYING_SALE",
  });
  const claimed = await h.invoke<{ outcome: string }>(
    "InputArchive",
    deletingId,
    "claimCleanup",
    {
      configCommit: COMMIT_A,
      expectedLocation: `artifacts/v1/04021/${COMMIT_A}/sources/assessor/${deletingId}.zip`,
      expectedSha256: sha256("x"),
      expectedBytes: 10,
    },
  );
  assert.equal(claimed.outcome, "claimed");
  await assert.rejects(
    h.invoke(
      "TransformWorker",
      salesKey,
      "reprocess",
      baseReq(deletingId, "r-deleting"),
    ),
    (err: { code?: number; message?: string }) =>
      err.code === 409 && /cleanup is deleting/.test(err.message ?? ""),
  );

  // Validated output already exists for the same slot on the same pin -> 409 (no replacement)!
  const rejRec = await archiveStatus(h, rejId);
  await seedValidatedOutput({
    h,
    root,
    county: rejRec.county,
    publicationGroup: "Sales History",
    configCommit: COMMIT_A,
    datasetId: "parcel_detail",
    transformId: "sales_history",
    sourceId: "assessor",
    runId: "other-run",
    recordKey: rejRec.recordKey,
    payload: "validated-already",
  });
  await assert.rejects(
    h.invoke(
      "TransformWorker",
      salesKey,
      "reprocess",
      baseReq(rejId, "r-slot-exists"),
    ),
    (err: { code?: number; message?: string }) =>
      err.code === 409 &&
      /Validated output already exists/.test(err.message ?? ""),
  );

  // Malformed requests and bad keys -> 400 / 404 / 409!
  await assert.rejects(
    h.invoke("TransformWorker", salesKey, "reprocess", null),
    (err: { code?: number }) => err.code === 400,
  );
  await assert.rejects(
    h.invoke("TransformWorker", salesKey, "reprocess", {
      ...baseReq(rejId, "r-extra"),
      extraField: true,
    }),
    (err: { code?: number }) => err.code === 400,
  );
  await assert.rejects(
    h.invoke("TransformWorker", salesKey, "reprocess", {
      ...baseReq(rejId, "r-bad-commit"),
      configCommit: COMMIT_B,
    }),
    (err: { code?: number }) => err.code === 400,
  );
  await assert.rejects(
    h.invoke(
      "TransformWorker",
      "bad-key",
      "reprocess",
      baseReq(rejId, "r-bad-key"),
    ),
    (err: { code?: number }) => err.code === 400,
  );
  await assert.rejects(
    h.invoke(
      "TransformWorker",
      salesKey,
      "reprocess",
      baseReq("s-" + "0".repeat(64), "r-missing"),
    ),
    (err: { code?: number }) => err.code === 404,
  );
});

test("reprocess enforces owner, generation, enabled, storage marker, conflict, stale plan, and pin guards", async (t) => {
  const root = await tmpRoot(t, "reprocess-guards-");
  const listPath = join(root, "pinal.csv");
  await writeFile(listPath, "parcel_id\nP-1\n");

  let activePlan = pinalPlan(COMMIT_A);
  const { cli: pubCli } = fakePublishCli(pinalPlanReport(activePlan));
  const cli: Cli = async (args, timeout, env) => {
    if (args[0] === "prepare" && args.includes("--plan"))
      return { ok: true as const, report: pinalPlanReport(activePlan) };
    if (args[0] === "prepare" && args[1] === "fetch")
      return handleFakeFetch(args, (row) => row);
    if (args[0] === "transform") {
      const tid = cliFlag(args, "--transform");
      const inputZip = cliFlag(args, "--input-zip");
      if (tid === "tax")
        return outcomeReport({
          inputZip,
          ...pinalMeta(tid, env),
          outcome: "rejected",
          reason: "NO_HOUSE_NUMBER",
        });
      const raw = await readFile(inputZip, "utf8");
      await writeFile(cliFlag(args, "--output-zip"), `tx:${tid}:${raw}`);
      return fakeTransformReport(pinalMeta(tid, env));
    }
    if (args[0] === "validate") return validateOk();
    return pubCli(args, timeout, env);
  };

  let mutConfig: Record<string, unknown> = {
    enabled: true,
    owner: "studio",
    generation: 1,
    ...pinalConfig(listPath, 1),
  };
  let extraCounties: Record<string, unknown> = {};
  let flipOwnerBeforeMutation = false;
  let ownerFilePath = "";

  const loadLive = async () =>
    readConfig(
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root },
        counties: { pinal: mutConfig, ...extraCounties },
      }),
    );

  const { c, h, ownerFile } = await setupSharedNode(
    root,
    "pinal",
    pinalConfig(listPath, 1),
    cli,
    {
      beforeRun: async (service, _key, name) => {
        if (
          service === "TransformWorker" &&
          name === "verify-owner" &&
          flipOwnerBeforeMutation
        ) {
          flipOwnerBeforeMutation = false;
          await writeOwner(ownerFilePath, "other-node", 2);
        }
      },
    },
    undefined,
    loadLive,
  );
  ownerFilePath = ownerFile;

  // Before reconcile: missing pinned plan -> 409!
  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
  const taxKey = transformWorkerKey("04021", "parcel_detail", "tax", COMMIT_A);
  const dummyId = "s-" + "1".repeat(64);
  await assert.rejects(
    h.invoke("TransformWorker", taxKey, "reprocess", {
      requestId: "g-no-plan",
      county: "pinal",
      owner: "studio",
      generation: 1,
      configCommit: COMMIT_A,
      archiveId: dummyId,
      expectedStatus: "rejected",
    }),
    (err: { code?: number; message?: string }) =>
      err.code === 409 && /pinned plan missing/.test(err.message ?? ""),
  );

  // Reconcile & acquire P-1 (tax rejected).
  await h.invoke("HarvestFleet", "studio", "reconcile");
  const pinnedPlan = await h.invoke<CountyPlan>(
    "HarvestFleet",
    "studio",
    "plan",
    "pinal",
  );
  assert.ok(pinnedPlan);
  h.sent.length = 0;
  await advanceSource(h, c, pinnedPlan, "assessor");
  await drainAll(h);
  const archiveId = (await listWork(h, dsKey, "tax", ["rejected"])).items[0]
    .archiveId;

  const req = (overrides?: Record<string, unknown>) => ({
    requestId: "g-req-" + Math.random().toString(36).slice(2, 8),
    county: "pinal",
    owner: "studio",
    generation: 1,
    configCommit: COMMIT_A,
    archiveId,
    expectedStatus: "rejected" as const,
    ...overrides,
  });

  // Wrong owner in request -> 403
  await assert.rejects(
    h.invoke("TransformWorker", taxKey, "reprocess", req({ owner: "other" })),
    (err: { code?: number }) => err.code === 403,
  );
  // Wrong generation in request -> 403
  await assert.rejects(
    h.invoke("TransformWorker", taxKey, "reprocess", req({ generation: 2 })),
    (err: { code?: number }) => err.code === 403,
  );
  // Disabled county -> 403
  mutConfig = { ...mutConfig, enabled: false };
  await assert.rejects(
    h.invoke("TransformWorker", taxKey, "reprocess", req()),
    (err: { code?: number }) => err.code === 403,
  );
  mutConfig = { ...mutConfig, enabled: true };

  // Conflicting enabled legacy county on same (fips, Tax) -> 403
  extraCounties = {
    "pinal-legacy": {
      enabled: true,
      owner: "studio",
      generation: 1,
      state: "AZ",
      fips: "04021",
      site: "pinal-legacy",
      dataGroup: "Tax",
      hosts: ["legacy.example.org"],
      prepare: { source: "legacy.example.org", list: listPath },
    },
  };
  await assert.rejects(
    h.invoke("TransformWorker", taxKey, "reprocess", req()),
    (err: { code?: number; message?: string }) =>
      err.code === 403 && /Ambiguous/.test(err.message ?? ""),
  );
  extraCounties = {};

  // Storage owner marker changed -> 403
  await writeOwner(ownerFile, "other-node", 2);
  await assert.rejects(
    h.invoke("TransformWorker", taxKey, "reprocess", req()),
    (err: { code?: number; message?: string }) =>
      err.code === 403 && /ownership marker/.test(err.message ?? ""),
  );
  await rm(join(root, ownerKey("pinal")));
  await assert.rejects(
    h.invoke("TransformWorker", taxKey, "reprocess", req()),
    (err: { code?: number }) => err.code === 403,
  );
  await writeOwner(ownerFile, "studio", 1);

  // Mid-flight owner flip right before DatasetTracker mutation -> 403, zero mutation!
  flipOwnerBeforeMutation = true;
  await assert.rejects(
    h.invoke("TransformWorker", taxKey, "reprocess", req()),
    (err: { code?: number }) => err.code === 403,
  );
  assert.equal(
    (await trackerStatus(h, dsKey)).counts.transforms.tax.rejected,
    1,
  );
  await writeOwner(ownerFile, "studio", 1);

  // Stale pinned plan (config dataGroups edited before reconcile) -> 409
  mutConfig = { ...mutConfig, dataGroups: ["County", "Tax"] };
  await assert.rejects(
    h.invoke("TransformWorker", taxKey, "reprocess", req()),
    (err: { code?: number; message?: string }) =>
      err.code === 409 && /stale/.test(err.message ?? ""),
  );

  // Plan re-pinned to a NEW configCommit (COMMIT_B) -> old COMMIT_A worker fails closed (409)!
  activePlan = {
    ...pinalPlan(COMMIT_B),
    dataGroups: ["County", "Tax"],
    transforms: {
      county: { dataset: "parcel_detail" },
      tax: { dataset: "parcel_detail" },
    },
    publications: { County: ["county"], Tax: ["tax"] },
  };
  await h.invoke("HarvestFleet", "studio", "sourceDone", {
    name: "pinal",
    sourceId: "assessor",
    again: false,
  });
  await h.invoke("HarvestFleet", "studio", "reconcile");
  assert.equal(
    (await h.invoke<CountyPlan>("HarvestFleet", "studio", "plan", "pinal"))
      ?.configCommit,
    COMMIT_B,
  );
  await assert.rejects(
    h.invoke("TransformWorker", taxKey, "reprocess", req()),
    (err: { code?: number; message?: string }) =>
      err.code === 409 &&
      /does not match requested pin/.test(err.message ?? ""),
  );
});

test("assembled dataset reprocess recovers rejected assembled archive without re-fetching sources or re-assembling", async (t) => {
  const root = await tmpRoot(t, "reprocess-assembled-");
  const listA = join(root, "assessor.csv");
  const listP = join(root, "permits.csv");
  await writeFile(listA, "parcel_id\nH-1\n");
  await writeFile(listP, "parcel_id\nH-1\n");

  const plan = hillsboroughPlan(COMMIT_A);
  let fetches = 0;
  let assemblies = 0;
  let rejectEnrichedTax = true;
  const txCalls: Record<string, number> = {};
  const { cli: pubCli } = fakePublishCli(pinalPlanReport(plan));

  const cli: Cli = async (args, timeout, env) => {
    if (args[0] === "prepare" && args[1] === "fetch") {
      fetches++;
      return handleFakeFetch(args, (row) => row);
    }
    if (args[0] === "prepare" && args[1] === "assemble") {
      assemblies++;
      const inputsFile = cliFlag(args, "--inputs");
      const outDir = cliFlag(args, "--output");
      const manifest = JSON.parse(await readFile(inputsFile, "utf8")) as {
        inputs: {
          source_id: string;
          key: string;
          ref: string;
          sha256: string;
        }[];
      };
      const recKey = "H-1";
      const digest = sha256(recKey);
      const rel = `records/${digest.slice(0, 2)}/${digest}.zip`;
      const abs = join(outDir, rel);
      const { mkdir } = await import("node:fs/promises");
      await mkdir(join(outDir, "records", digest.slice(0, 2)), {
        recursive: true,
      });
      const payload = `assembled:${recKey}`;
      await writeFile(abs, payload);
      const indexLine = JSON.stringify({
        record_key: recKey,
        archive: rel,
        archive_sha256: sha256(payload),
        captures: manifest.inputs.length,
        sources: manifest.inputs.map((i) => ({
          source_id: i.source_id,
          key: i.key,
          ref: i.ref,
          sha256: i.sha256,
        })),
      });
      await writeFile(join(outDir, "index.jsonl"), indexLine + "\n");
      return {
        ok: true as const,
        report: {
          command: "prepare",
          operation: "assemble",
          config_commit: env?.ELEPHANT_CLI_CONFIGURATIONS_REF,
          input: {
            state: "FL",
            county: "Hillsborough",
            dataset: "parcel_enriched",
          },
          script: {
            assembler: "by_parcel",
            step: "assemble",
            state: "FL",
            county: "Hillsborough",
            commit: env?.ELEPHANT_CLI_CONFIGURATIONS_REF,
          },
          count: 1,
          sources: { assessor: 1, permits: 1 },
        },
      };
    }
    if (args[0] === "transform") {
      const tid = cliFlag(args, "--transform");
      txCalls[tid] = (txCalls[tid] ?? 0) + 1;
      const inputZip = cliFlag(args, "--input-zip");
      const group =
        tid === "county"
          ? "County"
          : tid === "enriched_tax"
            ? "Tax"
            : "Sales History";
      const dataset = tid === "county" ? "parcel_detail" : "parcel_enriched";
      if (tid === "enriched_tax" && rejectEnrichedTax) {
        return outcomeReport({
          inputZip,
          transform: tid,
          dataset,
          dataGroup: group,
          state: "FL",
          county: "Hillsborough",
          commit: env?.ELEPHANT_CLI_CONFIGURATIONS_REF,
          outcome: "rejected",
          reason: "NO_HOUSE_NUMBER",
        });
      }
      const raw = await readFile(inputZip, "utf8");
      await writeFile(cliFlag(args, "--output-zip"), `tx:${tid}:${raw}`);
      return fakeTransformReport({
        transform: tid,
        dataset,
        dataGroup: group,
        state: "FL",
        county: "Hillsborough",
        commit: env?.ELEPHANT_CLI_CONFIGURATIONS_REF,
      });
    }
    if (args[0] === "validate") return validateOk();
    return pubCli(args, timeout, env);
  };

  const { c, h } = await setupSharedNode(
    root,
    "hillsborough",
    {
      state: "FL",
      hosts: [
        "assessor.hillsborough.example.org",
        "permits.hillsborough.example.org",
      ],
      dataGroups: ["County", "Tax", "Sales History"],
      sources: {
        assessor: {
          list: listA,
          batchSize: 10,
          pacing: { minGapMs: 100, concurrency: 1 },
        },
        permits: {
          list: listP,
          batchSize: 10,
          pacing: { minGapMs: 100, concurrency: 1 },
        },
      },
    },
    cli,
  );
  await h.invoke("HarvestFleet", "studio", "reconcile");
  const pinnedPlan = await h.invoke<CountyPlan>(
    "HarvestFleet",
    "studio",
    "plan",
    "hillsborough",
  );
  assert.ok(pinnedPlan);
  h.sent.length = 0;

  await advanceSource(h, c, pinnedPlan, "assessor");
  await advanceSource(h, c, pinnedPlan, "permits");
  await drainAll(h);

  assert.equal(fetches, 2);
  assert.equal(assemblies, 1);
  assert.deepEqual(txCalls, { county: 1, enriched_tax: 1, enriched_sales: 1 });

  const dsKey = datasetTrackerKey("12057", "parcel_enriched", COMMIT_A);
  const assembledId = (await listWork(h, dsKey, "enriched_tax", ["rejected"]))
    .items[0].archiveId;
  assert.ok(assembledId.startsWith("a-"));

  // Raw source archive rejected when passed to assembled transform worker (409/404).
  const srcList = await h.invoke<{ archiveIds: string[] }>(
    "DatasetTracker",
    dsKey,
    "listSourceInputs",
    { sourceId: "assessor" },
  );
  const enrichedTaxKey = transformWorkerKey(
    "12057",
    "parcel_enriched",
    "enriched_tax",
    COMMIT_A,
  );
  await assert.rejects(
    h.invoke("TransformWorker", enrichedTaxKey, "reprocess", {
      requestId: "op-wrong-src",
      county: "hillsborough",
      owner: "studio",
      generation: 1,
      configCommit: COMMIT_A,
      archiveId: srcList.archiveIds[0],
      expectedStatus: "rejected",
    }),
    (err: { code?: number }) => err.code === 409 || err.code === 404,
  );

  // Reprocess the retained assembled archive: no refetch, no re-assembly, no sibling repeat!
  rejectEnrichedTax = false;
  const res = await h.invoke<TransformReprocessResult>(
    "TransformWorker",
    enrichedTaxKey,
    "reprocess",
    {
      requestId: "op-asm-1",
      county: "hillsborough",
      owner: "studio",
      generation: 1,
      configCommit: COMMIT_A,
      archiveId: assembledId,
      expectedStatus: "rejected",
    },
  );
  assert.equal(res.woken, true);
  await drainAll(h);

  assert.equal(fetches, 2);
  assert.equal(assemblies, 1);
  assert.deepEqual(txCalls, { county: 1, enriched_tax: 2, enriched_sales: 1 });
  assert.equal((await archiveStatus(h, assembledId)).cleanup.phase, "deleted");
  assert.equal(await outputsCount(h, "12057", "Tax", COMMIT_A), 1);
});

test(
  "real Restate: HTTP ingress enforces ingressPrivate, guards, repeat-rejection idempotency, blocked branch resume, and cleanup",
  { skip: !restateBin, timeout: 60000 },
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), "reprocess-restate-"));
    const listPath = join(root, "pinal.csv");
    await writeFile(listPath, "parcel_id\nP-SKIP\nP-REJ\nP-BLK\n");

    const plan = pinalPlan(COMMIT_A);
    let fetches = 0;
    let rejectTax = true;
    let blockTax = true;
    const attempts: Record<string, number> = {
      county: 0,
      tax: 0,
      sales_history: 0,
    };
    const { cli: pubCli } = fakePublishCli(pinalPlanReport(plan));

    const cli: Cli = async (args, timeout, env) => {
      if (args[0] === "prepare" && args[1] === "fetch") {
        fetches++;
        return handleFakeFetch(args, (row) => row);
      }
      if (args[0] === "transform") {
        const tid = cliFlag(args, "--transform");
        attempts[tid] = (attempts[tid] ?? 0) + 1;
        const inputZip = cliFlag(args, "--input-zip");
        const raw = await readFile(inputZip, "utf8");
        if (tid === "sales_history" && raw.includes("P-SKIP")) {
          return outcomeReport({
            inputZip,
            ...pinalMeta(tid, env),
            outcome: "skipped",
            reason: "NO_QUALIFYING_SALE",
          });
        }
        if (tid === "tax") {
          if (raw.includes("P-REJ") && rejectTax) {
            return outcomeReport({
              inputZip,
              ...pinalMeta(tid, env),
              outcome: "rejected",
              reason: "NO_HOUSE_NUMBER",
            });
          }
          if (raw.includes("P-BLK") && blockTax) {
            return outcomeReport({
              inputZip,
              ...pinalMeta(tid, env),
              outcome: "blocked",
              reason: "INCOMPATIBLE_HANDLER",
            });
          }
        }
        await writeFile(cliFlag(args, "--output-zip"), `tx:${tid}:${raw}`);
        return fakeTransformReport(pinalMeta(tid, env));
      }
      if (args[0] === "validate") return validateOk();
      return pubCli(args, timeout, env);
    };

    const configPath = join(root, "config.yaml");
    const writeConfig = (countyOverrides?: Record<string, unknown>) =>
      writeFile(
        configPath,
        JSON.stringify({
          nodeId: "testnode",
          storage: { provider: "filesystem", root },
          counties: {
            pinal: {
              enabled: true,
              owner: "testnode",
              generation: 1,
              ...pinalConfig(listPath, 10),
              ...countyOverrides,
            },
          },
        }),
      );
    await writeConfig();

    let app: Awaited<ReturnType<typeof start>> | undefined;
    t.after(async () => {
      await app?.close();
    });
    const { port, ingress, admin } = await startRestate(t, restateBin!, root);
    app = await start({
      config: configPath,
      admin,
      ingress,
      port: port + 3,
      interval: 150,
      serviceOptions: {
        root,
        resolve: async () => ({ cli, version: "2.11.0-test" }),
      },
    });

    const post = (path: string, body?: unknown) =>
      fetch(ingress + path, {
        method: "POST",
        ...(body !== undefined
          ? {
              headers: { "content-type": "application/json" },
              body: JSON.stringify(body),
            }
          : {}),
      });
    const postJson = async <T>(
      path: string,
      body?: unknown,
    ): Promise<T | null> => {
      const res = await post(path, body);
      if (!res.ok) return null;
      return (await res.json()) as T;
    };

    const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
    const taxKey = transformWorkerKey(
      "04021",
      "parcel_detail",
      "tax",
      COMMIT_A,
    );
    const salesKey = transformWorkerKey(
      "04021",
      "parcel_detail",
      "sales_history",
      COMMIT_A,
    );

    // Wait for initial pass: county=3 completed, sales_history=2 completed + 1 skipped,
    // tax=1 completed + 1 rejected + 1 blocked!
    let initialDone = false;
    for (let i = 0; i < 150; i++) {
      const ds = await postJson<DatasetTrackerStatus>(
        `/DatasetTracker/${dsKey}/status`,
      );
      if (
        ds?.counts.transforms.county?.completed === 3 &&
        ds?.counts.transforms.sales_history?.completed === 2 &&
        ds?.counts.transforms.sales_history?.skipped === 1 &&
        ds?.counts.transforms.tax?.completed === 1 &&
        ds?.counts.transforms.tax?.rejected === 1 &&
        ds?.counts.transforms.tax?.blocked === 1
      ) {
        initialDone = true;
        break;
      }
      await wait(100);
    }
    assert.equal(initialDone, true);

    const taxWork = await postJson<TransformWorkPage>(
      `/DatasetTracker/${dsKey}/listTransformWork`,
      { transformId: "tax" },
    );
    assert.equal(taxWork?.items.length, 3);
    const skipId = taxWork!.items[0].archiveId;
    const rejId = taxWork!.items[1].archiveId;
    const blkId = taxWork!.items[2].archiveId;

    // 1. Internal mutation handlers MUST be ingressPrivate (rejected by Restate ingress)!
    const privTracker = await post(
      `/DatasetTracker/${dsKey}/reprocessTransform`,
      {
        archiveId: rejId,
        transformId: "tax",
        requestId: "priv-1",
        expectedStatus: "rejected",
      },
    );
    assert.ok(privTracker.status === 400 || privTracker.status === 403);
    assert.match(await privTracker.text(), /not public|private/i);
    const privArchive = await post(`/InputArchive/${rejId}/reprocessConsumer`, {
      consumerId: transformConsumerId("parcel_detail", "tax"),
      requestId: "priv-2",
      expectedStatus: "rejected",
    });
    assert.ok(privArchive.status === 400 || privArchive.status === 403);
    assert.match(await privArchive.text(), /not public|private/i);

    // 2. Bad guards / preconditions return exact HTTP 400/403/412/409!
    assert.equal(
      (await post(`/TransformWorker/${taxKey}/reprocess`, null)).status,
      400,
    );
    assert.equal(
      (
        await post(`/TransformWorker/${taxKey}/reprocess`, {
          requestId: "bad-owner",
          county: "pinal",
          owner: "wrong-node",
          generation: 1,
          configCommit: COMMIT_A,
          archiveId: rejId,
          expectedStatus: "rejected",
        })
      ).status,
      403,
    );
    assert.equal(
      (
        await post(`/TransformWorker/${salesKey}/reprocess`, {
          requestId: "bad-skip",
          county: "pinal",
          owner: "testnode",
          generation: 1,
          configCommit: COMMIT_A,
          archiveId: skipId,
          expectedStatus: "rejected",
        })
      ).status,
      409,
    );

    // 3. Reprocess P-REJ while P-BLK is still blocked -> 200, branchPaused=true, woken=false!
    const rejReq1 = {
      requestId: "restate-rej-1",
      county: "pinal",
      owner: "testnode",
      generation: 1,
      configCommit: COMMIT_A,
      archiveId: rejId,
      expectedStatus: "rejected" as const,
      expectedReason: "NO_HOUSE_NUMBER",
    };
    const r1 = await post(`/TransformWorker/${taxKey}/reprocess`, rejReq1);
    assert.equal(r1.status, 200);
    const r1Body = (await r1.json()) as TransformReprocessResult;
    assert.equal(r1Body.branchPaused, true);
    assert.equal(r1Body.branchResumed, false);
    assert.equal(r1Body.woken, false);

    // 4. Resume P-BLK (while rejectTax is still true!) -> P-BLK completes, P-REJ repeats rejection!
    blockTax = false;
    const r2 = await post(`/TransformWorker/${taxKey}/reprocess`, {
      requestId: "restate-blk-1",
      county: "pinal",
      owner: "testnode",
      generation: 1,
      configCommit: COMMIT_A,
      archiveId: blkId,
      expectedStatus: "blocked",
      expectedReason: "INCOMPATIBLE_HANDLER",
    });
    assert.equal(r2.status, 200);
    const r2Body = (await r2.json()) as TransformReprocessResult;
    assert.equal(r2Body.branchResumed, true);
    assert.equal(r2Body.woken, true);

    let afterResume = false;
    for (let i = 0; i < 150; i++) {
      const ds = await postJson<DatasetTrackerStatus>(
        `/DatasetTracker/${dsKey}/status`,
      );
      if (
        ds?.counts.transforms.tax?.completed === 2 &&
        ds?.counts.transforms.tax?.blocked === 0 &&
        ds?.counts.transforms.tax?.rejected === 1 &&
        ds?.counts.transforms.tax?.ready === 0
      ) {
        afterResume = true;
        break;
      }
      await wait(100);
    }
    assert.equal(afterResume, true);
    const taxCountAfterRepeat = attempts.tax;

    // 5. Delayed duplicate of restate-rej-1 AFTER repeat rejection -> HTTP 200 duplicate=true, no re-run!
    const dup = await post(`/TransformWorker/${taxKey}/reprocess`, rejReq1);
    assert.equal(dup.status, 200);
    const dupBody = (await dup.json()) as TransformReprocessResult;
    assert.equal(dupBody.duplicate, true);
    await wait(300);
    assert.equal(attempts.tax, taxCountAfterRepeat);

    // 6. Fix rejectTax and reprocess P-REJ with NEW requestId -> 3/3 completed & input cleaned up!
    rejectTax = false;
    const r3 = await post(`/TransformWorker/${taxKey}/reprocess`, {
      ...rejReq1,
      requestId: "restate-rej-2",
    });
    assert.equal(r3.status, 200);
    const r3Body = (await r3.json()) as TransformReprocessResult;
    assert.equal(r3Body.duplicate, false);
    assert.equal(r3Body.woken, true);

    let allRecovered = false;
    for (let i = 0; i < 150; i++) {
      const ds = await postJson<DatasetTrackerStatus>(
        `/DatasetTracker/${dsKey}/status`,
      );
      const arc = await postJson<InputArchiveStatus>(
        `/InputArchive/${rejId}/status`,
      );
      if (
        ds?.counts.transforms.tax?.completed === 3 &&
        ds?.counts.transforms.tax?.rejected === 0 &&
        arc?.cleanup.phase === "deleted"
      ) {
        allRecovered = true;
        break;
      }
      await wait(100);
    }
    assert.equal(allRecovered, true);

    assert.equal(fetches, 3);
    assert.equal(attempts.county, 3);
    assert.equal(attempts.sales_history, 3);
    const taxOutputs = await postJson<PublicationHandoffPage>(
      `/PublicationHandoff/${publicationHandoffKey("04021", "Tax")}/listOutputs`,
      { configCommit: COMMIT_A },
    );
    assert.equal(taxOutputs?.total, 3);

    // 7. Config stale plan (generation bump without owner/reconcile) -> 403; disabled -> 403!
    await writeConfig({ dataGroups: ["County", "Tax"] });
    assert.equal(
      (
        await post(`/TransformWorker/${taxKey}/reprocess`, {
          ...rejReq1,
          requestId: "after-stale-plan",
        })
      ).status,
      409,
    );
    await writeConfig({ enabled: false });
    assert.equal(
      (
        await post(`/TransformWorker/${taxKey}/reprocess`, {
          ...rejReq1,
          requestId: "after-disable",
        })
      ).status,
      403,
    );
  },
);
