import assert from "node:assert/strict";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { setTimeout as wait } from "node:timers/promises";
import { readConfig, type SharedInputCountyConfig } from "../src/config.ts";
import type { CountyPlan } from "../src/county-plan.ts";
import {
  transformWorkerKey,
  type TransformReprocessResult,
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
  drainAll,
  drainSent,
  fakeAtlas,
  fakePublishCli,
  fakeTransformOutcomeReport as outcomeReport,
  fakeTransformReport,
  handleFakeFetch,
  hillsboroughPlan,
  listWork,
  outputsCount,
  pinalConfig,
  pinalMeta,
  pinalPlan,
  planReport,
  seedValidatedOutput,
  setupSharedNode,
  sha256,
  startRestate,
  taxOnlyCounty,
  taxOnlyPlan,
  tmpRoot,
  trackerStatus,
  validateOk,
  workerStatus,
  writeOwner,
  type RuntimeHarness,
} from "./shared-input-harness.ts";

const restateBin = process.env.RESTATE_SERVER;
const PINAL_DS = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
const PINAL_TAX = transformWorkerKey("04021", "parcel_detail", "tax", COMMIT_A);
const PINAL_SALES = transformWorkerKey(
  "04021",
  "parcel_detail",
  "sales_history",
  COMMIT_A,
);

type TransformDecision =
  | {
      outcome: "skipped" | "rejected" | "blocked" | "retryable";
      reason: string;
    }
  | { error: string }
  | undefined;

function makePinalCli(
  getPlan: () => CountyPlan,
  decide: (tid: string, raw: string) => TransformDecision,
) {
  let fetches = 0;
  const attempts: Record<string, number> = {
    county: 0,
    tax: 0,
    sales_history: 0,
  };
  const { cli: pubCli } = fakePublishCli(planReport(getPlan()));
  const cli: Cli = async (args, timeout, env) => {
    if (args[0] === "prepare" && args.includes("--plan"))
      return { ok: true as const, report: planReport(getPlan()) };
    if (args[0] === "prepare" && args[1] === "fetch") {
      fetches++;
      return handleFakeFetch(args, (row) => row);
    }
    if (args[0] === "transform") {
      const tid = cliFlag(args, "--transform");
      attempts[tid] = (attempts[tid] ?? 0) + 1;
      const inputZip = cliFlag(args, "--input-zip");
      const raw = await readFile(inputZip, "utf8");
      const d = decide(tid, raw);
      if (d && "error" in d)
        return { ok: false as const, report: { error: d.error } };
      if (d)
        return outcomeReport({
          inputZip,
          ...pinalMeta(tid, env),
          outcome: d.outcome,
          reason: d.reason,
        });
      await writeFile(cliFlag(args, "--output-zip"), `tx:${tid}:${raw}`);
      return fakeTransformReport(pinalMeta(tid, env));
    }
    if (args[0] === "validate") return validateOk();
    return pubCli(args, timeout, env);
  };
  return {
    cli,
    attempts,
    get fetches() {
      return fetches;
    },
  };
}

async function pinAndAdvance(
  h: RuntimeHarness,
  c: SharedInputCountyConfig & { county: string },
  sources: string[] = ["assessor"],
) {
  await h.invoke("HarvestFleet", "studio", "reconcile");
  const pinned = await h.invoke<CountyPlan>(
    "HarvestFleet",
    "studio",
    "plan",
    c.county,
  );
  assert.ok(pinned);
  h.sent.length = 0;
  for (const s of sources) await advanceSource(h, c, pinned, s);
  return pinned;
}

const reprocessReq = (
  archiveId: string,
  requestId: string,
  overrides?: Record<string, unknown>,
) => ({
  requestId,
  county: "pinal",
  owner: "studio",
  generation: 1,
  configCommit: COMMIT_A,
  archiveId,
  expectedStatus: "rejected" as const,
  ...overrides,
});

const reprocess = (
  h: RuntimeHarness,
  key: string,
  archiveId: string,
  requestId: string,
  overrides?: Record<string, unknown>,
) =>
  h.invoke<TransformReprocessResult>(
    "TransformWorker",
    key,
    "reprocess",
    reprocessReq(archiveId, requestId, overrides),
  );

test("operator reprocess recovers retained rejected record on same pin without refetch or repeating siblings, then cleans up input", async (t) => {
  const root = await tmpRoot(t, "reprocess-rejected-");
  const listPath = join(root, "pinal.csv");
  await writeFile(listPath, "parcel_id\nP-1\n");

  const plan = pinalPlan(COMMIT_A);
  let rejectTax = true;
  const mock = makePinalCli(
    () => plan,
    (tid) =>
      tid === "tax" && rejectTax
        ? { outcome: "rejected", reason: "NO_HOUSE_NUMBER" }
        : undefined,
  );
  const { c, h } = await setupSharedNode(
    root,
    "pinal",
    { ...pinalConfig(listPath, 1), publish: HOURLY_LIVE },
    mock.cli,
    undefined,
    fakeAtlas().atlas,
  );

  await pinAndAdvance(h, c);
  await drainAll(h);
  assert.equal(mock.fetches, 1);
  assert.deepEqual(mock.attempts, { county: 1, tax: 1, sales_history: 1 });

  const archiveId = (await listWork(h, PINAL_DS, "tax", ["rejected"])).items[0]
    ?.archiveId;
  assert.ok(archiveId);
  const before = await archiveStatus(h, archiveId);
  assert.equal(before.cleanupEligible, false);
  assert.deepEqual(before.retainedBy, [
    transformConsumerId("parcel_detail", "tax"),
  ]);
  assert.equal(await outputsCount(h, "04021", "Tax", COMMIT_A), 0);

  rejectTax = false;
  const res = await reprocess(h, PINAL_TAX, archiveId, "op-tax-1", {
    expectedReason: "NO_HOUSE_NUMBER",
  });
  assert.equal(res.duplicate, false);
  assert.equal(res.previousStatus, "rejected");
  assert.equal(res.previousReason, "NO_HOUSE_NUMBER");
  assert.equal(res.branchResumed, false);
  assert.equal(res.woken, true);

  await drainAll(h);
  assert.equal(mock.fetches, 1);
  assert.deepEqual(mock.attempts, { county: 1, tax: 2, sales_history: 1 });
  assert.equal(await outputsCount(h, "04021", "Tax", COMMIT_A), 1);

  const ds = await trackerStatus(h, PINAL_DS);
  assert.equal(ds.counts.transforms.tax.rejected, 0);
  assert.equal(ds.counts.transforms.tax.completed, 1);

  const after = await archiveStatus(h, archiveId);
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
  // Calls 1-3 exhaust initial budget -> RETRY_EXHAUSTED; after reprocess, 4 & 5 fail
  // within the fresh 3-attempt budget and call 6 succeeds.
  const mock = makePinalCli(
    () => plan,
    (tid) =>
      tid === "tax" && ++taxCalls <= 5
        ? { error: "crash-" + taxCalls }
        : undefined,
  );
  const { c, h } = await setupSharedNode(
    root,
    "pinal",
    { ...pinalConfig(listPath, 1), retryMs: 1000 },
    mock.cli,
  );

  await pinAndAdvance(h, c);
  await drainAll(h);
  for (let i = 0; i < 2; i++) {
    h.advanceClock(10_000);
    await drainAll(h, { includeDelayed: true, maxSteps: 1 });
    await drainAll(h);
  }
  assert.equal(taxCalls, 3);

  const archiveId = (await listWork(h, PINAL_DS, "tax", ["rejected"])).items[0]
    .archiveId;
  const cBefore = (await archiveStatus(h, archiveId)).consumers[
    transformConsumerId("parcel_detail", "tax")
  ];
  assert.equal(cBefore.reason, "RETRY_EXHAUSTED");
  assert.equal(cBefore.unknownAttempts, 3);

  await reprocess(h, PINAL_TAX, archiveId, "op-budget-1", {
    expectedReason: "RETRY_EXHAUSTED",
  });

  // Fresh budget: attempts 1 & 2 stay "failed"; attempt 3 succeeds.
  await drainAll(h);
  assert.equal(taxCalls, 4);
  assert.equal(
    (await archiveStatus(h, archiveId)).consumers[
      transformConsumerId("parcel_detail", "tax")
    ].unknownAttempts,
    1,
  );

  h.advanceClock(10_000);
  await drainAll(h, { includeDelayed: true, maxSteps: 1 });
  await drainAll(h);
  assert.equal(taxCalls, 5);
  assert.equal(
    (await archiveStatus(h, archiveId)).consumers[
      transformConsumerId("parcel_detail", "tax")
    ].unknownAttempts,
    2,
  );

  h.advanceClock(10_000);
  await drainAll(h, { includeDelayed: true, maxSteps: 1 });
  await drainAll(h);
  assert.equal(taxCalls, 6);
  assert.equal((await archiveStatus(h, archiveId)).cleanup.phase, "deleted");
  assert.equal(await outputsCount(h, "04021", "Tax", COMMIT_A), 1);
});

test("blocked branch pause is cleared only when the blocked record is resumed, never by targeting a rejected record", async (t) => {
  const root = await tmpRoot(t, "reprocess-block-");
  const listPath = join(root, "pinal.csv");
  await writeFile(listPath, "parcel_id\nP-REJ\nP-BLK\nP-OK\n");

  const plan = pinalPlan(COMMIT_A);
  let rejectFirst = true;
  let blockTax = true;
  const mock = makePinalCli(
    () => plan,
    (tid, raw) => {
      if (tid !== "tax") return undefined;
      if (raw.includes("P-REJ") && rejectFirst)
        return { outcome: "rejected", reason: "NO_HOUSE_NUMBER" };
      if (raw.includes("P-BLK") && blockTax)
        return { outcome: "blocked", reason: "INCOMPATIBLE_HANDLER" };
      return undefined;
    },
  );
  const { c, h } = await setupSharedNode(
    root,
    "pinal",
    pinalConfig(listPath, 10),
    mock.cli,
  );

  await pinAndAdvance(h, c);
  await drainAll(h);

  const rejId = (await listWork(h, PINAL_DS, "tax", ["rejected"])).items[0]
    .archiveId;
  const blkId = (await listWork(h, PINAL_DS, "tax", ["blocked"])).items[0]
    .archiveId;
  const dsBefore = await trackerStatus(h, PINAL_DS);
  assert.equal(dsBefore.counts.transforms.county.completed, 3);
  assert.equal(dsBefore.counts.transforms.sales_history.completed, 3);
  assert.equal(dsBefore.counts.transforms.tax.ready, 1);
  assert.equal(mock.attempts.tax, 2);

  // Reprocessing P-REJ while P-BLK is still blocked keeps branch paused and does not wake.
  rejectFirst = false;
  const rejRes = await reprocess(h, PINAL_TAX, rejId, "op-rej-while-blocked");
  assert.equal(rejRes.branchResumed, false);
  assert.equal(rejRes.woken, false);
  await drainAll(h);
  assert.equal(mock.attempts.tax, 2);
  assert.equal(
    (await workerStatus(h, "04021", "parcel_detail", "tax"))?.blocked
      ?.archiveId,
    blkId,
  );

  // Resuming P-BLK clears pause and drains P-REJ, P-BLK, and P-OK without touching siblings.
  blockTax = false;
  const blkRes = await reprocess(h, PINAL_TAX, blkId, "op-resume-blk", {
    expectedStatus: "blocked",
    expectedReason: "INCOMPATIBLE_HANDLER",
  });
  assert.equal(blkRes.branchResumed, true);
  assert.equal(blkRes.woken, true);
  await drainAll(h);

  assert.equal(mock.fetches, 3);
  assert.equal(mock.attempts.county, 3);
  assert.equal(mock.attempts.sales_history, 3);
  assert.equal(mock.attempts.tax, 5);
  assert.equal(await outputsCount(h, "04021", "Tax", COMMIT_A), 3);
  const twAfter = await workerStatus(h, "04021", "parcel_detail", "tax");
  assert.equal(twAfter?.blocked, undefined);
  assert.equal(twAfter?.lastError, undefined);
});

test("reprocess is idempotent for delayed duplicates including repeat rejection and repeat block, and fails closed on conflicting requestId", async (t) => {
  const root = await tmpRoot(t, "reprocess-idempotent-");
  const listPath = join(root, "pinal.csv");
  await writeFile(listPath, "parcel_id\nP-REPEAT\n");

  const plan = pinalPlan(COMMIT_A);
  let taxMode: "reject" | "block" | "ok" = "reject";
  const mock = makePinalCli(
    () => plan,
    (tid) => {
      if (tid !== "tax") return undefined;
      if (taxMode === "reject")
        return { outcome: "rejected", reason: "NO_HOUSE_NUMBER" };
      if (taxMode === "block")
        return { outcome: "blocked", reason: "INCOMPATIBLE_HANDLER" };
      return undefined;
    },
  );
  const { c, h } = await setupSharedNode(
    root,
    "pinal",
    pinalConfig(listPath, 1),
    mock.cli,
  );

  await pinAndAdvance(h, c);
  await drainAll(h);
  assert.equal(mock.attempts.tax, 1);

  const archiveId = (await listWork(h, PINAL_DS, "tax", ["rejected"])).items[0]
    .archiveId;

  const first = await reprocess(h, PINAL_TAX, archiveId, "op-dup-1", {
    expectedReason: "NO_HOUSE_NUMBER",
  });
  assert.equal(first.duplicate, false);

  // Different requestId while already "ready" fails closed (412).
  await assert.rejects(
    reprocess(h, PINAL_TAX, archiveId, "op-dup-different", {
      expectedReason: "NO_HOUSE_NUMBER",
    }),
    (err: { code?: number; message?: string }) =>
      err.code === 412 && /is ready, expected rejected/.test(err.message ?? ""),
  );

  // Wake runs and repeats rejection; delayed duplicate of op-dup-1 MUST NOT re-run.
  await drainAll(h);
  assert.equal(mock.attempts.tax, 2);
  h.sent.length = 0;
  const dupAfterReject = await reprocess(h, PINAL_TAX, archiveId, "op-dup-1", {
    expectedReason: "NO_HOUSE_NUMBER",
  });
  assert.equal(dupAfterReject.duplicate, true);
  assert.equal(h.sent.length, 0);
  assert.equal(mock.attempts.tax, 2);

  // Conflicting reuse of op-dup-1 with different params fails closed (409).
  await assert.rejects(
    reprocess(h, PINAL_TAX, archiveId, "op-dup-1", {
      expectedReason: "VALIDATION_FAILED",
    }),
    (err: { code?: number; message?: string }) =>
      err.code === 409 && /Conflicting reuse/.test(err.message ?? ""),
  );

  // New requestId transitions to blocked; very late duplicate of op-dup-1 still does nothing.
  taxMode = "block";
  await reprocess(h, PINAL_TAX, archiveId, "op-dup-2", {
    expectedReason: "NO_HOUSE_NUMBER",
  });
  await drainAll(h);
  assert.equal(mock.attempts.tax, 3);
  assert.equal(
    (await workerStatus(h, "04021", "parcel_detail", "tax"))?.blocked?.reason,
    "INCOMPATIBLE_HANDLER",
  );
  const veryLateDup = await reprocess(h, PINAL_TAX, archiveId, "op-dup-1", {
    expectedReason: "NO_HOUSE_NUMBER",
  });
  assert.equal(veryLateDup.duplicate, true);

  // Resume blocked record -> repeat block -> delayed duplicate MUST NOT clear pause or wake.
  const third = await reprocess(h, PINAL_TAX, archiveId, "op-dup-3", {
    expectedStatus: "blocked",
    expectedReason: "INCOMPATIBLE_HANDLER",
  });
  assert.equal(third.branchResumed, true);
  await drainAll(h);
  assert.equal(mock.attempts.tax, 4);
  h.sent.length = 0;
  const dupAfterBlock = await reprocess(h, PINAL_TAX, archiveId, "op-dup-3", {
    expectedStatus: "blocked",
    expectedReason: "INCOMPATIBLE_HANDLER",
  });
  assert.equal(dupAfterBlock.duplicate, true);
  assert.equal(h.sent.length, 0);
  assert.equal(
    (await workerStatus(h, "04021", "parcel_detail", "tax"))?.blocked?.reason,
    "INCOMPATIBLE_HANDLER",
  );

  // Recover with fresh requestId op-dup-4.
  taxMode = "ok";
  await reprocess(h, PINAL_TAX, archiveId, "op-dup-4", {
    expectedStatus: "blocked",
    expectedReason: "INCOMPATIBLE_HANDLER",
  });
  await drainAll(h);
  assert.equal(mock.attempts.tax, 5);
  assert.equal(await outputsCount(h, "04021", "Tax", COMMIT_A), 1);
});

test("immediate wake and rewind recover rejected record under full retry overflow and blocked-after-scanOffset orphan", async (t) => {
  // Part A: 50 tracked retries + 1 overflow + 1 rejected at index 51 (all backoffs in future).
  const root = await tmpRoot(t, "reprocess-overflow-");
  const listPath = join(root, "pinal.csv");
  const rows = Array.from(
    { length: 52 },
    (_, i) => `P-${String(i).padStart(2, "0")}`,
  );
  await writeFile(listPath, ["parcel_id", ...rows].join("\n") + "\n");

  let rejectLast = true;
  const callsByParcel = new Map<string, number>();
  const mock = makePinalCli(
    () => taxOnlyPlan,
    (_tid, raw) => {
      const pid = /P-\d{2}/.exec(raw)?.[0] ?? "unknown";
      callsByParcel.set(pid, (callsByParcel.get(pid) ?? 0) + 1);
      if (pid === "P-51")
        return rejectLast
          ? { outcome: "rejected", reason: "NO_HOUSE_NUMBER" }
          : undefined;
      return { outcome: "retryable", reason: "TEMPORARY_UNAVAILABLE" };
    },
  );
  const { c, h } = await setupSharedNode(
    root,
    "pinal",
    { ...taxOnlyCounty(listPath, 100), retryMs: 60_000 },
    mock.cli,
  );

  await pinAndAdvance(h, c);
  await drainAll(h, { maxSteps: 200 });
  assert.equal(
    (await workerStatus(h, "04021", "parcel_detail", "tax"))?.pendingRetries,
    50,
  );

  const targetId = (await listWork(h, PINAL_DS, "tax", ["rejected"], 100))
    .items[0].archiveId;
  rejectLast = false;
  const res = await reprocess(h, PINAL_TAX, targetId, "op-overflow-1");
  assert.equal(res.woken, true);

  // Drain ONLY immediate (non-delayed) messages: P-51 runs immediately without waiting for retries.
  await drainAll(h, { maxSteps: 50 });
  assert.equal(callsByParcel.get("P-51"), 2);
  assert.equal(callsByParcel.get("P-00"), 1);
  assert.equal(await outputsCount(h, "04021", "Tax", COMMIT_A), 1);

  // Part B: P-0 retries and hits block AFTER scanOffset already passed index 1 -> resume rewinds to 0.
  const rootB = await tmpRoot(t, "reprocess-orphan-");
  const listB = join(rootB, "pinal.csv");
  await writeFile(listB, "parcel_id\nP-0\nP-1\n");
  let p0Attempt = 0;
  const mockB = makePinalCli(
    () => taxOnlyPlan,
    (_tid, raw) => {
      if (!raw.includes("P-0")) return undefined;
      p0Attempt++;
      if (p0Attempt === 1)
        return { outcome: "retryable", reason: "TEMPORARY_UNAVAILABLE" };
      if (p0Attempt === 2)
        return { outcome: "blocked", reason: "INCOMPATIBLE_HANDLER" };
      return undefined;
    },
  );
  const { c: cB, h: hB } = await setupSharedNode(
    rootB,
    "pinal",
    taxOnlyCounty(listB, 10),
    mockB.cli,
  );

  await pinAndAdvance(hB, cB);
  await drainAll(hB);
  hB.advanceClock(5000);
  await drainAll(hB, { includeDelayed: true, maxSteps: 1 });
  await drainAll(hB);
  assert.equal(p0Attempt, 2);

  const p0Id = (await listWork(hB, PINAL_DS, "tax", ["blocked"])).items[0]
    .archiveId;
  const resB = await reprocess(hB, PINAL_TAX, p0Id, "op-rewind-0", {
    expectedStatus: "blocked",
  });
  assert.equal(resB.branchResumed, true);
  assert.equal(resB.woken, true);
  await drainAll(hB);
  assert.equal(p0Attempt, 3);
  assert.equal(await outputsCount(hB, "04021", "Tax", COMMIT_A), 2);
});

test("reprocess refuses skipped, completed, ready, failed, claimed/deleted inputs, validated slot outputs, and malformed requests", async (t) => {
  const root = await tmpRoot(t, "reprocess-precond-");
  const listPath = join(root, "pinal.csv");
  await writeFile(listPath, "parcel_id\nP-SKIP\nP-OK\nP-FAIL\nP-REJ\n");

  const plan = pinalPlan(COMMIT_A);
  const mock = makePinalCli(
    () => plan,
    (tid, raw) => {
      if (tid !== "sales_history") return undefined;
      if (raw.includes("P-SKIP"))
        return { outcome: "skipped", reason: "NO_QUALIFYING_SALE" };
      if (raw.includes("P-FAIL"))
        return { outcome: "retryable", reason: "TEMPORARY_UNAVAILABLE" };
      if (raw.includes("P-REJ"))
        return { outcome: "rejected", reason: "NO_HOUSE_NUMBER" };
      return undefined;
    },
  );
  const { c, h } = await setupSharedNode(
    root,
    "pinal",
    pinalConfig(listPath, 10),
    mock.cli,
  );

  await pinAndAdvance(h, c);
  const [skipId, okId, failId, rejId] = (
    await listWork(h, PINAL_DS, "sales_history")
  ).items.map((x) => x.archiveId);

  // Ready -> 412.
  await assert.rejects(
    reprocess(h, PINAL_SALES, okId, "r-ready"),
    (err: { code?: number }) => err.code === 412,
  );

  // Run only sales_history so P-SKIP is skipped while retained by siblings -> 412 / 400.
  await drainSent(
    h,
    (m) => m.to === "TransformWorker" && m.key === PINAL_SALES && !m.delayMs,
  );
  assert.equal((await archiveStatus(h, skipId)).cleanup.phase, "retained");
  await assert.rejects(
    reprocess(h, PINAL_SALES, skipId, "r-skip-retained"),
    (err: { code?: number; message?: string }) =>
      err.code === 412 &&
      /is skipped, expected rejected/.test(err.message ?? ""),
  );
  await assert.rejects(
    reprocess(h, PINAL_SALES, skipId, "r-skip-status", {
      expectedStatus: "skipped",
    }),
    (err: { code?: number }) => err.code === 400,
  );

  // Drain siblings + cleanup -> P-SKIP and P-OK deleted (409); P-FAIL retrying (412); reason mismatch (412).
  await drainAll(h);
  await assert.rejects(
    reprocess(h, PINAL_SALES, skipId, "r-skip-del"),
    (err: { code?: number; message?: string }) =>
      err.code === 409 && /cleanup is deleted/.test(err.message ?? ""),
  );
  await assert.rejects(
    reprocess(h, PINAL_SALES, okId, "r-ok-del"),
    (err: { code?: number }) => err.code === 409,
  );
  await assert.rejects(
    reprocess(h, PINAL_SALES, failId, "r-fail"),
    (err: { code?: number; message?: string }) =>
      err.code === 412 &&
      /is failed, expected rejected/.test(err.message ?? ""),
  );
  await assert.rejects(
    reprocess(h, PINAL_SALES, rejId, "r-reason", {
      expectedReason: "VALIDATION_FAILED",
    }),
    (err: { code?: number; message?: string }) =>
      err.code === 412 && /NO_HOUSE_NUMBER/.test(err.message ?? ""),
  );

  // Claimed for deletion (cleanup.phase === "deleting") -> 409.
  const deletingId = sourceArchiveKey({
    fips: "04021",
    configCommit: COMMIT_A,
    sourceId: "assessor",
    runId: "claim-test",
    recordIndex: 1,
  });
  const delLoc = `artifacts/v1/04021/${COMMIT_A}/sources/assessor/${deletingId}.zip`;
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
      location: delLoc,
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
  await h.invoke("InputArchive", deletingId, "claimCleanup", {
    configCommit: COMMIT_A,
    expectedLocation: delLoc,
    expectedSha256: sha256("x"),
    expectedBytes: 10,
  });
  await assert.rejects(
    reprocess(h, PINAL_SALES, deletingId, "r-deleting"),
    (err: { code?: number; message?: string }) =>
      err.code === 409 && /cleanup is deleting/.test(err.message ?? ""),
  );

  // Validated output already present for the same slot on the same pin -> 409.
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
    reprocess(h, PINAL_SALES, rejId, "r-slot-exists"),
    (err: { code?: number; message?: string }) =>
      err.code === 409 &&
      /Validated output already exists/.test(err.message ?? ""),
  );

  // Malformed payloads/keys (400) and unknown archive (404).
  for (const bad of [
    null,
    { ...reprocessReq(rejId, "r-extra"), extraField: true },
    reprocessReq(rejId, "r-bad-commit", { configCommit: COMMIT_B }),
  ]) {
    await assert.rejects(
      h.invoke("TransformWorker", PINAL_SALES, "reprocess", bad),
      (err: { code?: number }) => err.code === 400,
    );
  }
  await assert.rejects(
    reprocess(h, "bad-key", rejId, "r-bad-key"),
    (err: { code?: number }) => err.code === 400,
  );
  await assert.rejects(
    reprocess(h, PINAL_SALES, "s-" + "0".repeat(64), "r-missing"),
    (err: { code?: number }) => err.code === 404,
  );
});

test("reprocess enforces owner, generation, enabled, storage marker, conflict, stale plan, and pin guards", async (t) => {
  const root = await tmpRoot(t, "reprocess-guards-");
  const listPath = join(root, "pinal.csv");
  await writeFile(listPath, "parcel_id\nP-1\n");

  let activePlan = pinalPlan(COMMIT_A);
  const mock = makePinalCli(
    () => activePlan,
    (tid) =>
      tid === "tax"
        ? { outcome: "rejected", reason: "NO_HOUSE_NUMBER" }
        : undefined,
  );

  let mutConfig: Record<string, unknown> = {
    enabled: true,
    owner: "studio",
    generation: 1,
    ...pinalConfig(listPath, 1),
  };
  let extraCounties: Record<string, unknown> = {};
  let flipOwnerBeforeMutation = false;
  let ownerFilePath = "";

  const { c, h, ownerFile } = await setupSharedNode(
    root,
    "pinal",
    pinalConfig(listPath, 1),
    mock.cli,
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
    async () =>
      readConfig(
        JSON.stringify({
          nodeId: "studio",
          storage: { provider: "filesystem", root },
          counties: { pinal: mutConfig, ...extraCounties },
        }),
      ),
  );
  ownerFilePath = ownerFile;

  // Missing pinned plan -> 409.
  await assert.rejects(
    reprocess(h, PINAL_TAX, "s-" + "1".repeat(64), "g-no-plan"),
    (err: { code?: number; message?: string }) =>
      err.code === 409 && /pinned plan missing/.test(err.message ?? ""),
  );

  await pinAndAdvance(h, c);
  await drainAll(h);
  const archiveId = (await listWork(h, PINAL_DS, "tax", ["rejected"])).items[0]
    .archiveId;
  let seq = 0;
  const call = (overrides?: Record<string, unknown>) =>
    reprocess(h, PINAL_TAX, archiveId, "g-" + ++seq, overrides);

  await assert.rejects(
    call({ owner: "other" }),
    (e: { code?: number }) => e.code === 403,
  );
  await assert.rejects(
    call({ generation: 2 }),
    (e: { code?: number }) => e.code === 403,
  );

  mutConfig = { ...mutConfig, enabled: false };
  await assert.rejects(call(), (e: { code?: number }) => e.code === 403);
  mutConfig = { ...mutConfig, enabled: true };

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
    call(),
    (e: { code?: number; message?: string }) =>
      e.code === 403 && /Ambiguous/.test(e.message ?? ""),
  );
  extraCounties = {};

  await writeOwner(ownerFile, "other-node", 2);
  await assert.rejects(
    call(),
    (e: { code?: number; message?: string }) =>
      e.code === 403 && /ownership marker/.test(e.message ?? ""),
  );
  await rm(join(root, ownerKey("pinal")));
  await assert.rejects(call(), (e: { code?: number }) => e.code === 403);
  await writeOwner(ownerFile, "studio", 1);

  // Mid-flight owner flip right before DatasetTracker mutation -> 403, zero mutation.
  flipOwnerBeforeMutation = true;
  await assert.rejects(call(), (e: { code?: number }) => e.code === 403);
  assert.equal(
    (await trackerStatus(h, PINAL_DS)).counts.transforms.tax.rejected,
    1,
  );
  await writeOwner(ownerFile, "studio", 1);

  // Stale pinned plan (dataGroups changed before reconcile) -> 409.
  mutConfig = { ...mutConfig, dataGroups: ["County", "Tax"] };
  await assert.rejects(
    call(),
    (e: { code?: number; message?: string }) =>
      e.code === 409 && /stale/.test(e.message ?? ""),
  );

  // Plan re-pinned to COMMIT_B -> old COMMIT_A worker fails closed (409).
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
  await assert.rejects(
    call(),
    (e: { code?: number; message?: string }) =>
      e.code === 409 && /does not match requested pin/.test(e.message ?? ""),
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
  const { cli: pubCli } = fakePublishCli(planReport(plan));

  const cli: Cli = async (args, timeout, env) => {
    if (args[0] === "prepare" && args[1] === "fetch") {
      fetches++;
      return handleFakeFetch(args, (row) => row);
    }
    if (args[0] === "prepare" && args[1] === "assemble") {
      assemblies++;
      const manifest = JSON.parse(
        await readFile(cliFlag(args, "--inputs"), "utf8"),
      ) as {
        inputs: {
          source_id: string;
          key: string;
          ref: string;
          sha256: string;
        }[];
      };
      const outDir = cliFlag(args, "--output");
      const digest = sha256("H-1");
      const rel = `records/${digest.slice(0, 2)}/${digest}.zip`;
      await mkdir(join(outDir, "records", digest.slice(0, 2)), {
        recursive: true,
      });
      const payload = "assembled:H-1";
      await writeFile(join(outDir, rel), payload);
      await writeFile(
        join(outDir, "index.jsonl"),
        JSON.stringify({
          record_key: "H-1",
          archive: rel,
          archive_sha256: sha256(payload),
          captures: manifest.inputs.length,
          sources: manifest.inputs.map((i) => ({
            source_id: i.source_id,
            key: i.key,
            ref: i.ref,
            sha256: i.sha256,
          })),
        }) + "\n",
      );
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
      const meta = {
        transform: tid,
        dataset: tid === "county" ? "parcel_detail" : "parcel_enriched",
        dataGroup:
          tid === "county"
            ? "County"
            : tid === "enriched_tax"
              ? "Tax"
              : "Sales History",
        state: "FL",
        county: "Hillsborough",
        commit: env?.ELEPHANT_CLI_CONFIGURATIONS_REF,
      };
      if (tid === "enriched_tax" && rejectEnrichedTax)
        return outcomeReport({
          inputZip,
          ...meta,
          outcome: "rejected",
          reason: "NO_HOUSE_NUMBER",
        });
      const raw = await readFile(inputZip, "utf8");
      await writeFile(cliFlag(args, "--output-zip"), `tx:${tid}:${raw}`);
      return fakeTransformReport(meta);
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
  await pinAndAdvance(h, c, ["assessor", "permits"]);
  await drainAll(h);
  assert.equal(fetches, 2);
  assert.equal(assemblies, 1);

  const dsKey = datasetTrackerKey("12057", "parcel_enriched", COMMIT_A);
  const assembledId = (await listWork(h, dsKey, "enriched_tax", ["rejected"]))
    .items[0].archiveId;
  const enrichedTaxKey = transformWorkerKey(
    "12057",
    "parcel_enriched",
    "enriched_tax",
    COMMIT_A,
  );

  // Raw source archive rejected when passed to assembled transform worker.
  const srcList = await h.invoke<{ archiveIds: string[] }>(
    "DatasetTracker",
    dsKey,
    "listSourceInputs",
    { sourceId: "assessor" },
  );
  await assert.rejects(
    reprocess(h, enrichedTaxKey, srcList.archiveIds[0], "op-wrong-src", {
      county: "hillsborough",
    }),
    (err: { code?: number }) => err.code === 409 || err.code === 404,
  );

  rejectEnrichedTax = false;
  const res = await reprocess(h, enrichedTaxKey, assembledId, "op-asm-1", {
    county: "hillsborough",
  });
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
    let rejectTax = true;
    let blockTax = true;
    const mock = makePinalCli(
      () => plan,
      (tid, raw) => {
        if (tid === "sales_history" && raw.includes("P-SKIP"))
          return { outcome: "skipped", reason: "NO_QUALIFYING_SALE" };
        if (tid === "tax" && raw.includes("P-REJ") && rejectTax)
          return { outcome: "rejected", reason: "NO_HOUSE_NUMBER" };
        if (tid === "tax" && raw.includes("P-BLK") && blockTax)
          return { outcome: "blocked", reason: "INCOMPATIBLE_HANDLER" };
        return undefined;
      },
    );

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
        resolve: async () => ({ cli: mock.cli, version: "2.11.0-test" }),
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
    const postJson = async <T>(path: string, body?: unknown) => {
      const res = await post(path, body);
      return res.ok ? ((await res.json()) as T) : null;
    };
    const pollUntil = async (fn: () => Promise<boolean>) => {
      for (let i = 0; i < 150; i++) {
        if (await fn()) return true;
        await wait(100);
      }
      return false;
    };

    assert.equal(
      await pollUntil(async () => {
        const ds = await postJson<DatasetTrackerStatus>(
          `/DatasetTracker/${PINAL_DS}/status`,
        );
        return (
          ds?.counts.transforms.county?.completed === 3 &&
          ds?.counts.transforms.sales_history?.skipped === 1 &&
          ds?.counts.transforms.tax?.rejected === 1 &&
          ds?.counts.transforms.tax?.blocked === 1
        );
      }),
      true,
    );

    const [skipId, rejId, blkId] = (await postJson<TransformWorkPage>(
      `/DatasetTracker/${PINAL_DS}/listTransformWork`,
      { transformId: "tax" },
    ))!.items.map((x) => x.archiveId);

    // Internal mutation handlers stay ingressPrivate.
    const privTracker = await post(
      `/DatasetTracker/${PINAL_DS}/reprocessTransform`,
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

    const httpReq = (
      archiveId: string,
      requestId: string,
      overrides?: Record<string, unknown>,
    ) =>
      reprocessReq(archiveId, requestId, { owner: "testnode", ...overrides });

    assert.equal(
      (await post(`/TransformWorker/${PINAL_TAX}/reprocess`, null)).status,
      400,
    );
    assert.equal(
      (
        await post(
          `/TransformWorker/${PINAL_TAX}/reprocess`,
          httpReq(rejId, "bad-owner", { owner: "wrong-node" }),
        )
      ).status,
      403,
    );
    assert.equal(
      (
        await post(
          `/TransformWorker/${PINAL_SALES}/reprocess`,
          httpReq(skipId, "bad-skip"),
        )
      ).status,
      409,
    );

    // Reprocess P-REJ while P-BLK is blocked -> stays paused, woken=false.
    const rejReq1 = httpReq(rejId, "restate-rej-1", {
      expectedReason: "NO_HOUSE_NUMBER",
    });
    const r1 = await post(`/TransformWorker/${PINAL_TAX}/reprocess`, rejReq1);
    assert.equal(r1.status, 200);
    const r1Body = (await r1.json()) as TransformReprocessResult;
    assert.equal(r1Body.branchResumed, false);
    assert.equal(r1Body.woken, false);

    // Resume P-BLK while rejectTax is still true -> P-BLK completes, P-REJ repeats rejection.
    blockTax = false;
    const r2 = await post(
      `/TransformWorker/${PINAL_TAX}/reprocess`,
      httpReq(blkId, "restate-blk-1", {
        expectedStatus: "blocked",
        expectedReason: "INCOMPATIBLE_HANDLER",
      }),
    );
    assert.equal(r2.status, 200);
    assert.equal(
      ((await r2.json()) as TransformReprocessResult).branchResumed,
      true,
    );

    assert.equal(
      await pollUntil(async () => {
        const ds = await postJson<DatasetTrackerStatus>(
          `/DatasetTracker/${PINAL_DS}/status`,
        );
        return (
          ds?.counts.transforms.tax?.completed === 2 &&
          ds?.counts.transforms.tax?.blocked === 0 &&
          ds?.counts.transforms.tax?.rejected === 1 &&
          ds?.counts.transforms.tax?.ready === 0
        );
      }),
      true,
    );
    const taxCountAfterRepeat = mock.attempts.tax;

    // Delayed duplicate after repeat rejection -> HTTP 200 duplicate=true, no re-run.
    const dup = await post(`/TransformWorker/${PINAL_TAX}/reprocess`, rejReq1);
    assert.equal(dup.status, 200);
    assert.equal(
      ((await dup.json()) as TransformReprocessResult).duplicate,
      true,
    );
    await wait(300);
    assert.equal(mock.attempts.tax, taxCountAfterRepeat);

    // Fix rejectTax and reprocess with a new requestId -> 3/3 completed & input deleted.
    rejectTax = false;
    const r3 = await post(`/TransformWorker/${PINAL_TAX}/reprocess`, {
      ...rejReq1,
      requestId: "restate-rej-2",
    });
    assert.equal(r3.status, 200);
    assert.equal(
      await pollUntil(async () => {
        const ds = await postJson<DatasetTrackerStatus>(
          `/DatasetTracker/${PINAL_DS}/status`,
        );
        const arc = await postJson<InputArchiveStatus>(
          `/InputArchive/${rejId}/status`,
        );
        return (
          ds?.counts.transforms.tax?.completed === 3 &&
          arc?.cleanup.phase === "deleted"
        );
      }),
      true,
    );

    assert.equal(mock.fetches, 3);
    assert.equal(mock.attempts.county, 3);
    assert.equal(mock.attempts.sales_history, 3);
    assert.equal(
      (
        await postJson<PublicationHandoffPage>(
          `/PublicationHandoff/${publicationHandoffKey("04021", "Tax")}/listOutputs`,
          { configCommit: COMMIT_A },
        )
      )?.total,
      3,
    );

    // Stale plan -> 409; disabled county -> 403.
    await writeConfig({ dataGroups: ["County", "Tax"] });
    assert.equal(
      (
        await post(`/TransformWorker/${PINAL_TAX}/reprocess`, {
          ...rejReq1,
          requestId: "after-stale-plan",
        })
      ).status,
      409,
    );
    await writeConfig({ enabled: false });
    assert.equal(
      (
        await post(`/TransformWorker/${PINAL_TAX}/reprocess`, {
          ...rejReq1,
          requestId: "after-disable",
        })
      ).status,
      403,
    );
  },
);
