import assert from "node:assert/strict";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { setTimeout as wait } from "node:timers/promises";
import { readConfig } from "../src/config.ts";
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
  archiveStatus,
  cliFlag,
  drainAll,
  drainSent,
  fakeAssembleReport,
  fakeAtlas,
  fakePublishCli,
  fakeTransformOutcomeReport as outcomeReport,
  fakeTransformReport,
  handleFakeFetch,
  hillsboroughConfig,
  hillsboroughPlan,
  listWork,
  outputsCount,
  pinAndAdvance,
  pinalConfig,
  pinalMeta,
  pinalPlan,
  planReport,
  seedValidatedOutput,
  setupSharedNode,
  sha256,
  startRestate,
  stepDelayed,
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

const rejectsWith = (code: number, re?: RegExp) => (err: unknown) => {
  const e = err as { code?: number; message?: string };
  return e.code === code && (!re || re.test(e.message ?? ""));
};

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
  for (let i = 0; i < 2; i++) await stepDelayed(h, 10_000);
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

  await stepDelayed(h, 10_000);
  assert.equal(taxCalls, 5);
  assert.equal(
    (await archiveStatus(h, archiveId)).consumers[
      transformConsumerId("parcel_detail", "tax")
    ].unknownAttempts,
    2,
  );

  await stepDelayed(h, 10_000);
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
    rejectsWith(412, /is ready, expected rejected/),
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
    rejectsWith(409, /Conflicting reuse/),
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
  await stepDelayed(hB, 5000);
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
    rejectsWith(412),
  );

  // Run only sales_history so P-SKIP is skipped while retained by siblings -> 412 / 400.
  await drainSent(
    h,
    (m) => m.to === "TransformWorker" && m.key === PINAL_SALES && !m.delayMs,
  );
  assert.equal((await archiveStatus(h, skipId)).cleanup.phase, "retained");
  await assert.rejects(
    reprocess(h, PINAL_SALES, skipId, "r-skip-retained"),
    rejectsWith(412, /is skipped, expected rejected/),
  );
  await assert.rejects(
    reprocess(h, PINAL_SALES, skipId, "r-skip-status", {
      expectedStatus: "skipped",
    }),
    rejectsWith(400),
  );

  // Drain siblings + cleanup -> P-SKIP and P-OK deleted (409); P-FAIL retrying (412); reason mismatch (412).
  await drainAll(h);
  await assert.rejects(
    reprocess(h, PINAL_SALES, skipId, "r-skip-del"),
    rejectsWith(409, /cleanup is deleted/),
  );
  await assert.rejects(
    reprocess(h, PINAL_SALES, okId, "r-ok-del"),
    rejectsWith(409),
  );
  await assert.rejects(
    reprocess(h, PINAL_SALES, failId, "r-fail"),
    rejectsWith(412, /is failed, expected rejected/),
  );
  await assert.rejects(
    reprocess(h, PINAL_SALES, rejId, "r-reason", {
      expectedReason: "VALIDATION_FAILED",
    }),
    rejectsWith(412, /NO_HOUSE_NUMBER/),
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
    rejectsWith(409, /cleanup is deleting/),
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
    rejectsWith(409, /Validated output already exists/),
  );

  // Malformed payloads/keys (400) and unknown archive (404).
  for (const bad of [
    null,
    { ...reprocessReq(rejId, "r-extra"), extraField: true },
    reprocessReq(rejId, "r-bad-commit", { configCommit: COMMIT_B }),
  ]) {
    await assert.rejects(
      h.invoke("TransformWorker", PINAL_SALES, "reprocess", bad),
      rejectsWith(400),
    );
  }
  await assert.rejects(
    reprocess(h, "bad-key", rejId, "r-bad-key"),
    rejectsWith(400),
  );
  await assert.rejects(
    reprocess(h, PINAL_SALES, "s-" + "0".repeat(64), "r-missing"),
    rejectsWith(404),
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
    rejectsWith(409, /pinned plan missing/),
  );

  await pinAndAdvance(h, c);
  await drainAll(h);
  const archiveId = (await listWork(h, PINAL_DS, "tax", ["rejected"])).items[0]
    .archiveId;
  let seq = 0;
  const call = (overrides?: Record<string, unknown>) =>
    reprocess(h, PINAL_TAX, archiveId, "g-" + ++seq, overrides);

  await assert.rejects(call({ owner: "other" }), rejectsWith(403));
  await assert.rejects(call({ generation: 2 }), rejectsWith(403));

  mutConfig = { ...mutConfig, enabled: false };
  await assert.rejects(call(), rejectsWith(403));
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
  await assert.rejects(call(), rejectsWith(403, /Ambiguous/));
  extraCounties = {};

  await writeOwner(ownerFile, "other-node", 2);
  await assert.rejects(call(), rejectsWith(403, /ownership marker/));
  await rm(join(root, ownerKey("pinal")));
  await assert.rejects(call(), rejectsWith(403));
  await writeOwner(ownerFile, "studio", 1);

  // Mid-flight owner flip right before DatasetTracker mutation -> 403, zero mutation.
  flipOwnerBeforeMutation = true;
  await assert.rejects(call(), rejectsWith(403));
  assert.equal(
    (await trackerStatus(h, PINAL_DS)).counts.transforms.tax.rejected,
    1,
  );
  await writeOwner(ownerFile, "studio", 1);

  // Stale pinned plan (dataGroups changed before reconcile) -> 409.
  mutConfig = { ...mutConfig, dataGroups: ["County", "Tax"] };
  await assert.rejects(call(), rejectsWith(409, /stale/));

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
    rejectsWith(409, /does not match requested pin/),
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
      const inputsPath = cliFlag(args, "--inputs");
      const outDir = cliFlag(args, "--output");
      const manifest = JSON.parse(await readFile(inputsPath, "utf8")) as {
        inputs: {
          source_id: string;
          key: string;
          ref: string;
          sha256: string;
        }[];
      };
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
      return fakeAssembleReport({
        state: "FL",
        county: "Hillsborough",
        dataset: "parcel_enriched",
        assembler: "by_parcel",
        inputsPath,
        outDir,
        commit: env!.ELEPHANT_CLI_CONFIGURATIONS_REF!,
        count: 1,
        sources: { assessor: 1, permits: 1 },
      });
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
    hillsboroughConfig(listA, listP, 10),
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
    rejectsWith(409),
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

const seedTaxOutput = (
  h: RuntimeHarness,
  root: string,
  county: InputArchiveStatus["county"],
  configCommit: string,
  runId: string,
  recordKey: string,
  payload: string,
) =>
  seedValidatedOutput({
    h,
    root,
    county,
    publicationGroup: "Tax",
    configCommit,
    datasetId: "parcel_detail",
    transformId: "tax",
    sourceId: "assessor",
    runId,
    recordKey,
    payload,
  });

test("reprocess refuses existing validated pin-A slot output even after pin B becomes latest writer or across A->B->A writes, without wake or mutation", async (t) => {
  const root = await tmpRoot(t, "reprocess-cross-pin-");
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
  const archiveId = (await listWork(h, PINAL_DS, "tax", ["rejected"])).items[0]
    .archiveId;
  const rec = await archiveStatus(h, archiveId);
  const handoffKey = publicationHandoffKey("04021", "Tax");

  rejectTax = false;
  const seed = (configCommit: string, runId: string, payload: string) =>
    seedTaxOutput(
      h,
      root,
      rec.county,
      configCommit,
      runId,
      rec.recordKey,
      payload,
    );

  // 1. Existing validated output on COMMIT_A blocks reprocess with 409.
  const outA1 = await seed(COMMIT_A, "other-a1", "valid-a1");
  // Idempotent replay of recordOutput stays no-op.
  const outA1Replay = await seed(COMMIT_A, "other-a1", "valid-a1");
  assert.equal(outA1Replay.workId, outA1.workId);
  assert.equal(await outputsCount(h, "04021", "Tax", COMMIT_A), 1);

  h.sent.length = 0;
  await assert.rejects(
    reprocess(h, PINAL_TAX, archiveId, "op-after-a1"),
    rejectsWith(409, /Validated output already exists/),
  );
  assert.equal(h.sent.length, 0);

  // 2. COMMIT_B writes the same slot -> B becomes latest in listSlots, yet A still refuses with 409.
  const outB1 = await seed(COMMIT_B, "other-b1", "valid-b1");
  assert.equal(outB1.slotId, outA1.slotId);
  const slotsAfterB1 = await h.invoke<PublicationHandoffPage>(
    "PublicationHandoff",
    handoffKey,
    "listSlots",
  );
  assert.equal(slotsAfterB1.items.length, 1);
  assert.equal(slotsAfterB1.items[0].workId, outB1.workId);

  h.sent.length = 0;
  await assert.rejects(
    reprocess(h, PINAL_TAX, archiveId, "op-after-b1"),
    rejectsWith(409, /Validated output already exists/),
  );
  assert.equal(h.sent.length, 0);
  assert.equal(
    (await trackerStatus(h, PINAL_DS)).counts.transforms.tax.rejected,
    1,
  );
  assert.equal((await archiveStatus(h, archiveId)).cleanup.phase, "retained");
  assert.equal(await outputsCount(h, "04021", "Tax", COMMIT_A), 1);
  assert.equal(mock.attempts.tax, 1);

  // 3. Ordinary new-evidence replacement on A (A -> B -> A) and another B write keep listOutputs/listSlots and 409 protection intact.
  const outA2 = await seed(COMMIT_A, "other-a2", "valid-a2");
  assert.notEqual(outA2.workId, outA1.workId);
  assert.equal(await outputsCount(h, "04021", "Tax", COMMIT_A), 2);
  const outB2 = await seed(COMMIT_B, "other-b2", "valid-b2");
  assert.equal(await outputsCount(h, "04021", "Tax", COMMIT_B), 2);
  const slotsAfterB2 = await h.invoke<PublicationHandoffPage>(
    "PublicationHandoff",
    handoffKey,
    "listSlots",
  );
  assert.equal(slotsAfterB2.items[0].workId, outB2.workId);

  h.sent.length = 0;
  await assert.rejects(
    reprocess(h, PINAL_TAX, archiveId, "op-after-aba"),
    rejectsWith(409, /Validated output already exists/),
  );
  assert.equal(h.sent.length, 0);
  assert.equal(await outputsCount(h, "04021", "Tax", COMMIT_A), 2);
  assert.equal((await archiveStatus(h, archiveId)).cleanup.phase, "retained");
});

test("reprocess allows valid recovery on pin A when only pin B has the slot in newly written state (both when A has 0 outputs and when A has other indexed outputs)", async (t) => {
  const root = await tmpRoot(t, "reprocess-b-only-");
  const listPath = join(root, "pinal.csv");
  await writeFile(listPath, "parcel_id\nP-1\nP-2\n");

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
    { ...pinalConfig(listPath, 10), publish: HOURLY_LIVE },
    mock.cli,
    undefined,
    fakeAtlas().atlas,
  );

  await pinAndAdvance(h, c);
  await drainAll(h);
  const [p1Id, p2Id] = (
    await listWork(h, PINAL_DS, "tax", ["rejected"])
  ).items.map((x) => x.archiveId);
  const [p1Rec, p2Rec] = await Promise.all([
    archiveStatus(h, p1Id),
    archiveStatus(h, p2Id),
  ]);

  // Seed validated outputs on COMMIT_B ONLY for both P-1 and P-2.
  const bP1 = await seedTaxOutput(
    h,
    root,
    p1Rec.county,
    COMMIT_B,
    "b-run-1",
    p1Rec.recordKey,
    "b-only-p1",
  );
  const bP2 = await seedTaxOutput(
    h,
    root,
    p2Rec.county,
    COMMIT_B,
    "b-run-2",
    p2Rec.recordKey,
    "b-only-p2",
  );
  assert.equal(await outputsCount(h, "04021", "Tax", COMMIT_A), 0);
  assert.equal(await outputsCount(h, "04021", "Tax", COMMIT_B), 2);

  // Case 1: pin A has 0 outputs, only pin B holds P-1's slot -> recovery succeeds.
  rejectTax = false;
  const r1 = await reprocess(h, PINAL_TAX, p1Id, "op-b-only-p1");
  assert.equal(r1.woken, true);
  await drainAll(h);
  assert.equal(await outputsCount(h, "04021", "Tax", COMMIT_A), 1);
  assert.equal((await archiveStatus(h, p1Id)).cleanup.phase, "deleted");

  // Case 2: pin A now has 1 indexed output (for P-1) while only pin B holds P-2's slot -> recovery succeeds.
  const r2 = await reprocess(h, PINAL_TAX, p2Id, "op-b-only-p2");
  assert.equal(r2.woken, true);
  await drainAll(h);
  assert.equal(await outputsCount(h, "04021", "Tax", COMMIT_A), 2);
  assert.equal((await archiveStatus(h, p2Id)).cleanup.phase, "deleted");

  // Subsequent B writes on P-1 do not erase A's indexed per-pin slot presence.
  await seedTaxOutput(
    h,
    root,
    p1Rec.county,
    COMMIT_B,
    "b-run-3",
    p1Rec.recordKey,
    "b-again-p1",
  );
  const handoffKey = publicationHandoffKey("04021", "Tax");
  for (const slotId of [bP1.slotId, bP2.slotId]) {
    const res = await h.invoke<{ status: string }>(
      "PublicationHandoff",
      handoffKey,
      "lookupSlot",
      { configCommit: COMMIT_A, slotId },
    );
    assert.equal(res.status, "present");
  }
});

test("reprocess handles pre-index persisted handoffs in O(1): fails closed with 409 when cross-pin slot is unverifiable and still allows provably absent slots", async (t) => {
  const root = await tmpRoot(t, "reprocess-legacy-");
  const listPath = join(root, "pinal.csv");
  await writeFile(listPath, "parcel_id\nP-1\nP-2\nP-3\nP-4\n");

  const plan = pinalPlan(COMMIT_A);
  let rejectTax = true;
  const handoffGets: string[] = [];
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
    { ...pinalConfig(listPath, 10), publish: HOURLY_LIVE },
    mock.cli,
    {
      onGet: (service, _key, stateKey) => {
        if (service === "PublicationHandoff") handoffGets.push(stateKey);
      },
    },
    fakeAtlas().atlas,
  );

  await pinAndAdvance(h, c);
  await drainAll(h);
  const [p1Id, p2Id, p3Id, p4Id] = (
    await listWork(h, PINAL_DS, "tax", ["rejected"])
  ).items.map((x) => x.archiveId);
  const [p1Rec, p2Rec, p3Rec, p4Rec] = await Promise.all(
    [p1Id, p2Id, p3Id, p4Id].map((id) => archiveStatus(h, id)),
  );
  const handoffKey = publicationHandoffKey("04021", "Tax");
  const handoffState = () => h.stores.get(`PublicationHandoff::${handoffKey}`)!;
  const stripIndex = () => {
    for (const k of handoffState().keys()) {
      if (k.startsWith("pinSlot:") || k.startsWith("pinSlotIndexed:"))
        handoffState().delete(k);
    }
  };
  const seed = (
    configCommit: string,
    runId: string,
    recordKey: string,
    payload: string,
  ) =>
    seedTaxOutput(
      h,
      root,
      p1Rec.county,
      configCommit,
      runId,
      recordKey,
      payload,
    );

  // Legacy Case 1: pin A has 0 outputs while pre-index pin B holds P-4 -> provably absent on A -> allowed.
  await seed(COMMIT_B, "legacy-b-p4", p4Rec.recordKey, "b-p4");
  stripIndex();
  rejectTax = false;
  handoffGets.length = 0;
  const rZeroPinA = await reprocess(h, PINAL_TAX, p4Id, "op-legacy-zero-a");
  assert.equal(rZeroPinA.woken, true);
  assert.ok(handoffGets.length <= 2);
  assert.ok(handoffGets.every((k) => !k.startsWith("pinWork:")));
  await drainAll(h);
  assert.equal(await outputsCount(h, "04021", "Tax", COMMIT_A), 1);
  assert.equal((await archiveStatus(h, p4Id)).cleanup.phase, "deleted");

  // Simulate pre-index persisted handoff where COMMIT_A wrote P-1 + 30 unrelated slots BEFORE upgrade.
  await seed(COMMIT_A, "legacy-a-p1", p1Rec.recordKey, "a-p1");
  for (let i = 0; i < 30; i++)
    await seed(COMMIT_A, `legacy-hist-${i}`, `HIST-${i}`, `hist-${i}`);
  stripIndex();
  // Legacy Case 1b: pre-index A holds P-1 as latest slot -> detected as "present" -> 409.
  await assert.rejects(
    reprocess(h, PINAL_TAX, p1Id, "op-legacy-p1-still-latest"),
    rejectsWith(409, /Validated output already exists/),
  );
  // COMMIT_B then writes P-1 (cross-pin overwrite) AND P-2 (B-only slot).
  await seed(COMMIT_B, "legacy-b-p1", p1Rec.recordKey, "b-p1");
  await seed(COMMIT_B, "legacy-b-p2", p2Rec.recordKey, "b-p2");
  stripIndex();

  const outputsBeforeLegacyChecks = await outputsCount(
    h,
    "04021",
    "Tax",
    COMMIT_A,
  );
  const attemptsBeforeLegacyChecks = mock.attempts.tax;

  // Legacy Case 2: pre-index A had P-1, then B became latest -> 409 fail closed, O(1) reads, no wake/mutation.
  handoffGets.length = 0;
  h.sent.length = 0;
  await assert.rejects(
    reprocess(h, PINAL_TAX, p1Id, "op-legacy-p1-after-b"),
    rejectsWith(409, /pre-index pin/),
  );
  assert.equal(h.sent.length, 0);
  assert.ok(handoffGets.length <= 5);
  assert.ok(handoffGets.every((k) => !k.startsWith("pinWork:")));
  assert.equal((await archiveStatus(h, p1Id)).cleanup.phase, "retained");

  // Legacy Case 3: pre-index A has unindexed outputs and B holds P-2 -> conservative 409 fail closed (no scan).
  handoffGets.length = 0;
  h.sent.length = 0;
  await assert.rejects(
    reprocess(h, PINAL_TAX, p2Id, "op-legacy-p2-b-only"),
    rejectsWith(409, /pre-index pin/),
  );
  assert.equal(h.sent.length, 0);
  assert.ok(handoffGets.length <= 5);
  assert.ok(handoffGets.every((k) => !k.startsWith("pinWork:")));
  assert.equal((await archiveStatus(h, p2Id)).cleanup.phase, "retained");
  assert.equal(
    await outputsCount(h, "04021", "Tax", COMMIT_A),
    outputsBeforeLegacyChecks,
  );
  assert.equal(mock.attempts.tax, attemptsBeforeLegacyChecks);

  // Legacy Case 4: pre-index A gets a post-upgrade write for another slot -> MUST NOT mark A as fully indexed!
  await seed(COMMIT_A, "post-upgrade-extra", "EXTRA-1", "extra-1");
  await assert.rejects(
    reprocess(h, PINAL_TAX, p1Id, "op-legacy-p1-after-post-write"),
    rejectsWith(409, /pre-index pin/),
  );

  // Legacy Case 5: pre-index A has unindexed outputs, but NO pin ever wrote P-3 -> provably absent via slot:P-3=null -> allowed.
  handoffGets.length = 0;
  const rUnwritten = await reprocess(h, PINAL_TAX, p3Id, "op-legacy-p3");
  assert.equal(rUnwritten.woken, true);
  assert.ok(handoffGets.length <= 4);
  assert.ok(handoffGets.every((k) => !k.startsWith("pinWork:")));
  await drainAll(h);
  assert.equal((await archiveStatus(h, p3Id)).cleanup.phase, "deleted");
  // Post-upgrade P-3 write on legacy pin A populates pinSlot:A:P-3, so even after B writes P-3 it is "present" in O(1).
  const bP3 = await seed(COMMIT_B, "post-b-p3", p3Rec.recordKey, "b-p3");
  handoffGets.length = 0;
  const p3Lookup = await h.invoke<{ status: string }>(
    "PublicationHandoff",
    handoffKey,
    "lookupSlot",
    { configCommit: COMMIT_A, slotId: bP3.slotId },
  );
  assert.equal(p3Lookup.status, "present");
  assert.ok(handoffGets.length <= 2);

  // Malformed lookupSlot input fails closed as TerminalError.
  await assert.rejects(
    h.invoke("PublicationHandoff", handoffKey, "lookupSlot", null),
    /Invalid pinned config commit/,
  );
  await assert.rejects(
    h.invoke("PublicationHandoff", handoffKey, "lookupSlot", {
      configCommit: COMMIT_A,
      slotId: "",
    }),
    /Invalid slotId/,
  );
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
        expectedStatus: "rejected",
      },
    );
    assert.ok(privTracker.status === 400 || privTracker.status === 403);
    assert.match(await privTracker.text(), /not public|private/i);
    const privArchive = await post(`/InputArchive/${rejId}/reprocessConsumer`, {
      consumerId: transformConsumerId("parcel_detail", "tax"),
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
