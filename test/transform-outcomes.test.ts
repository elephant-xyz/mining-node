import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { chmod, mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import test from "node:test";
import { setTimeout as wait } from "node:timers/promises";
import AdmZip from "adm-zip";
import type { CountyPlan } from "../src/county-plan.ts";
import {
  transformWorkerKey,
  validateTransformOutcomeReport,
  type TransformWorkerStatus,
} from "../src/dataset-dispatch.ts";
import type { InputCleanupOutcome } from "../src/input-cleanup.ts";
import {
  datasetTracker,
  datasetTrackerKey,
  inputArchive,
  transformConsumerId,
  type DatasetTrackerStatus,
  type InputArchiveStatus,
  type TransformWorkPage,
} from "../src/input-state.ts";
import { start } from "../src/main.ts";
import { elephantCli, type Cli } from "../src/mortgage-publish.ts";
import {
  publicationHandoffKey,
  type PublicationHandoffPage,
} from "../src/publication-handoff.ts";
import {
  sharedPublisherKey,
  type SharedPublisherStatus,
} from "../src/shared-publisher.ts";
import {
  COMMIT_A,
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
  outputsCount,
  pacing,
  pinalConfig,
  pinalPlan,
  setupSharedNode,
  startRestate,
  taxOnlyCounty,
  taxOnlyPlan,
  tmpRoot,
  trackerStatus,
  validateOk,
  wakeTransform,
  writeOwner,
  type RuntimeHarness,
} from "./shared-input-harness.ts";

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

async function stepDelayed(
  h: RuntimeHarness,
  advanceMs: number,
  maxSteps = 200,
) {
  h.advanceClock(advanceMs);
  await drainAll(h, { includeDelayed: true, maxSteps: 1 });
  await drainAll(h, { maxSteps });
}

test("missing sale skip does not interfere with County+Tax publishing, releases only its own reader, and never retries", async (t) => {
  const root = await tmpRoot(t, "outcome-skip-");
  const listPath = join(root, "pinal.csv");
  await writeFile(listPath, "parcel_id\nP-NO-SALE\n");

  const plan = pinalPlan(COMMIT_A);
  let fetches = 0;
  const attemptsByTransform: Record<string, number> = {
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
      attemptsByTransform[tid] = (attemptsByTransform[tid] ?? 0) + 1;
      const inputZip = cliFlag(args, "--input-zip");
      if (tid === "sales_history") {
        return outcomeReport({
          inputZip,
          ...pinalMeta(tid, env),
          outcome: "skipped",
          reason: "NO_QUALIFYING_SALE",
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
  assert.equal(fetches, 1);

  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
  const archiveId = (await listWork(h, dsKey, "sales_history")).items[0]
    .archiveId;

  // Run ONLY sales_history first: skip must release ONLY sales_history's reader.
  const salesKey = transformWorkerKey(
    "04021",
    "parcel_detail",
    "sales_history",
    COMMIT_A,
  );
  const salesWakeIdx = h.sent.findIndex(
    (m) => m.to === "TransformWorker" && m.key === salesKey,
  );
  assert.ok(salesWakeIdx >= 0);
  const salesWake = h.sent.splice(salesWakeIdx, 1)[0];
  await h.invoke(
    salesWake.to,
    salesWake.key,
    salesWake.method,
    salesWake.input,
  );

  const arcAfterSkipOnly = await archiveStatus(h, archiveId);
  assert.equal(arcAfterSkipOnly.cleanupEligible, false);
  assert.deepEqual(arcAfterSkipOnly.retainedBy.sort(), [
    transformConsumerId("parcel_detail", "county"),
    transformConsumerId("parcel_detail", "tax"),
  ]);
  const salesConsumer =
    arcAfterSkipOnly.consumers[
      transformConsumerId("parcel_detail", "sales_history")
    ];
  assert.equal(salesConsumer.status, "skipped");
  assert.equal(salesConsumer.reason, "NO_QUALIFYING_SALE");
  assert.equal(salesConsumer.lastError, undefined);

  await drainAll(h);
  assert.equal(attemptsByTransform.county, 1);
  assert.equal(attemptsByTransform.tax, 1);
  assert.equal(attemptsByTransform.sales_history, 1);

  const dsAfter = await trackerStatus(h, dsKey);
  assert.equal(dsAfter.counts.transforms.county.completed, 1);
  assert.equal(dsAfter.counts.transforms.tax.completed, 1);
  assert.equal(dsAfter.counts.transforms.sales_history.completed, 0);
  assert.equal(dsAfter.counts.transforms.sales_history.skipped, 1);
  assert.equal(dsAfter.counts.transforms.sales_history.failed, 0);
  assert.equal(dsAfter.counts.transforms.sales_history.rejected, 0);
  assert.equal(dsAfter.counts.transforms.sales_history.blocked, 0);

  const skippedPage = await listWork(h, dsKey, "sales_history", ["skipped"]);
  assert.equal(skippedPage.items.length, 1);
  assert.equal(skippedPage.items[0].archiveId, archiveId);

  const arcFinal = await archiveStatus(h, archiveId);
  assert.equal(arcFinal.cleanupEligible, true);
  assert.deepEqual(arcFinal.retainedBy, []);
  assert.equal(arcFinal.cleanup.phase, "deleted");
  assert.equal(
    arcFinal.consumers[transformConsumerId("parcel_detail", "sales_history")]
      .reason,
    "NO_QUALIFYING_SALE",
  );

  assert.equal(await outputsCount(h, "04021", "County", COMMIT_A), 1);
  assert.equal(await outputsCount(h, "04021", "Tax", COMMIT_A), 1);
  assert.equal(await outputsCount(h, "04021", "Sales History", COMMIT_A), 0);

  const nudgeAll = async () => {
    for (const group of ["County", "Tax", "Sales History"]) {
      await h.invoke(
        "SharedPublisher",
        sharedPublisherKey("04021", group),
        "nudge",
        {
          expectedOwner: "studio",
          expectedGeneration: 1,
          expectedConfigCommit: COMMIT_A,
        },
      );
    }
    await drainAll(h);
  };
  await nudgeAll();
  h.advanceClock(3600_000);
  await nudgeAll();

  const pubStatus = (group: string) =>
    h.invoke<SharedPublisherStatus>(
      "SharedPublisher",
      sharedPublisherKey("04021", group),
      "status",
    );
  assert.equal((await pubStatus("County")).stage, "published");
  assert.equal((await pubStatus("County")).counts.activeSlots, 1);
  assert.equal((await pubStatus("Tax")).stage, "published");
  assert.equal((await pubStatus("Tax")).counts.activeSlots, 1);
  assert.equal((await pubStatus("Sales History")).stage, "empty");
  assert.equal((await pubStatus("Sales History")).counts.activeSlots, 0);

  const salesTw = await workerStatus(
    h,
    "04021",
    "parcel_detail",
    "sales_history",
  );
  assert.equal(salesTw.pendingRetries, 0);
  assert.equal(salesTw.nextRetryAt, undefined);

  await wakeTransform(
    h,
    c,
    pinnedPlan,
    "parcel_detail",
    "sales_history",
    "Sales History",
  );
  h.advanceClock(61_000);
  await h.invoke("HarvestFleet", "studio", "reconcile");
  assert.equal(
    h.sent.filter((m) => m.to === "TransformWorker" && m.key === salesKey)
      .length,
    0,
  );
  assert.equal(attemptsByTransform.sales_history, 1);
  assert.equal(fetches, 1);
});

test("explicit reject and genuine valid:false validation failures reject and retain archive without retry, while transient validate infra errors retry", async (t) => {
  const root = await tmpRoot(t, "outcome-reject-");
  const listPath = join(root, "pinal.csv");
  await writeFile(
    listPath,
    "parcel_id\nP-NO-ADDR\nP-INVALID-DOC\nP-VAL-INFRA\n",
  );

  const plan = pinalPlan(COMMIT_A);
  const countyAttempts = new Map<string, number>();
  let fetches = 0;

  const cli: Cli = async (args, _timeout, env) => {
    if (args[0] === "prepare" && args[1] === "fetch") {
      fetches++;
      return handleFakeFetch(args, (row) => row);
    }
    if (args[0] === "transform") {
      const tid = cliFlag(args, "--transform");
      const inputZip = cliFlag(args, "--input-zip");
      const pid = (
        JSON.parse(await readFile(inputZip, "utf8")) as { parcel_id: string }
      ).parcel_id;
      if (tid === "county")
        countyAttempts.set(pid, (countyAttempts.get(pid) ?? 0) + 1);
      if (tid === "county" && pid === "P-NO-ADDR") {
        return outcomeReport({
          inputZip,
          ...pinalMeta(tid, env),
          outcome: "rejected",
          reason: "NO_HOUSE_NUMBER",
        });
      }
      await writeFile(cliFlag(args, "--output-zip"), `tx:${tid}:${pid}`);
      return fakeTransformReport(pinalMeta(tid, env));
    }
    if (args[0] === "validate") {
      const outputZip = args[1];
      const content = await readFile(outputZip, "utf8");
      if (content === "tx:county:P-INVALID-DOC") {
        return {
          ok: false,
          report: {
            command: "validate",
            input: outputZip,
            kind: "property",
            valid: false,
            data_groups: 1,
            error_count: 2,
          },
        };
      }
      if (content === "tx:county:P-VAL-INFRA") {
        const attempt = countyAttempts.get("P-VAL-INFRA") ?? 0;
        if (attempt === 1)
          throw Error(
            "elephant-cli validate could not run: schema manifest missing",
          );
        if (attempt === 2)
          return {
            ok: false,
            report: {
              command: "validate",
              error: "transient schema cache unavailable",
            },
          };
      }
      return validateOk();
    }
    throw Error("Unexpected CLI args: " + args.join(" "));
  };

  const { c, h } = await setupSharedNode(
    root,
    "pinal",
    { retryMs: 1000, ...pinalConfig(listPath, 10) },
    cli,
  );

  await advanceSource(h, c, plan, "assessor");
  assert.equal(fetches, 3);
  await drainAll(h);

  assert.equal(countyAttempts.get("P-NO-ADDR"), 1);
  assert.equal(countyAttempts.get("P-INVALID-DOC"), 1);
  assert.equal(countyAttempts.get("P-VAL-INFRA"), 1);

  await stepDelayed(h, 1000);
  assert.equal(countyAttempts.get("P-VAL-INFRA"), 2);
  await stepDelayed(h, 2000);
  assert.equal(countyAttempts.get("P-VAL-INFRA"), 3);

  h.advanceClock(60_000);
  await wakeTransform(h, c, plan, "parcel_detail", "county", "County");
  assert.equal(countyAttempts.get("P-NO-ADDR"), 1);
  assert.equal(countyAttempts.get("P-INVALID-DOC"), 1);
  assert.equal(fetches, 3);

  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
  const ds = await trackerStatus(h, dsKey);
  assert.equal(ds.counts.transforms.county.completed, 1);
  assert.equal(ds.counts.transforms.county.rejected, 2);
  assert.equal(ds.counts.transforms.county.failed, 0);
  assert.equal(ds.counts.transforms.tax.completed, 3);
  assert.equal(ds.counts.transforms.sales_history.completed, 3);

  const rejectedPage = await listWork(h, dsKey, "county", ["rejected"]);
  assert.equal(rejectedPage.items.length, 2);

  const [noAddrArcId, invalidDocArcId] = rejectedPage.items.map(
    (i) => i.archiveId,
  );
  const noAddrArc = await archiveStatus(h, noAddrArcId);
  assert.equal(noAddrArc.cleanupEligible, false);
  assert.deepEqual(noAddrArc.retainedBy, [
    transformConsumerId("parcel_detail", "county"),
  ]);
  assert.equal(
    noAddrArc.consumers[transformConsumerId("parcel_detail", "county")].reason,
    "NO_HOUSE_NUMBER",
  );
  assert.equal(
    noAddrArc.consumers[transformConsumerId("parcel_detail", "county")]
      .lastError,
    undefined,
  );

  const invalidDocArc = await archiveStatus(h, invalidDocArcId);
  assert.equal(invalidDocArc.cleanupEligible, false);
  assert.equal(
    invalidDocArc.consumers[transformConsumerId("parcel_detail", "county")]
      .reason,
    "VALIDATION_FAILED",
  );
  assert.match(
    invalidDocArc.consumers[transformConsumerId("parcel_detail", "county")]
      .lastError ?? "",
    /error_count=2/,
  );

  assert.equal(noAddrArc.archive.kind, "storage");
  const cleanupRes = await h.invoke<InputCleanupOutcome>(
    "InputCleanup",
    noAddrArcId,
    "cleanup",
    {
      countyName: "pinal",
      owner: "studio",
      generation: 1,
      configCommit: COMMIT_A,
      archiveId: noAddrArcId,
      expectedLocation: noAddrArc.archive.location,
      expectedSha256: noAddrArc.archive.sha256,
      expectedBytes: noAddrArc.archive.bytes,
      retryMs: 1000,
    },
  );
  assert.equal(cleanupRes.outcome, "retained");
  assert.equal(await outputsCount(h, "04021", "County", COMMIT_A), 1);

  const countyTw = await workerStatus(h, "04021", "parcel_detail", "county");
  assert.equal(countyTw.pendingRetries, 0);
  assert.equal(countyTw.nextRetryAt, undefined);
  assert.equal(countyTw.lastError, undefined);
});

test("known temporary retryable retries beyond three attempts with exponential backoff, while unknown errors quarantine at three durable attempts with RETRY_EXHAUSTED", async (t) => {
  const root = await tmpRoot(t, "outcome-retry-");
  const listPath = join(root, "pinal.csv");
  await writeFile(listPath, "parcel_id\nP-TEMP\nP-UNKNOWN\n");

  const attempts = new Map<string, number>();
  let fetches = 0;

  const cli: Cli = async (args, _timeout, env) => {
    if (args[0] === "prepare" && args[1] === "fetch") {
      fetches++;
      return handleFakeFetch(args, (row) => row);
    }
    if (args[0] === "transform") {
      const inputZip = cliFlag(args, "--input-zip");
      const pid = (
        JSON.parse(await readFile(inputZip, "utf8")) as { parcel_id: string }
      ).parcel_id;
      const n = (attempts.get(pid) ?? 0) + 1;
      attempts.set(pid, n);
      if (pid === "P-TEMP" && n <= 4) {
        return outcomeReport({
          inputZip,
          ...pinalMeta("tax", env),
          outcome: "retryable",
          reason: "TEMPORARY_UNAVAILABLE",
        });
      }
      if (pid === "P-UNKNOWN") {
        return {
          ok: false,
          report: {
            command: "transform",
            error: "Transform failed: TypeError: skip is not a function",
          },
        };
      }
      await writeFile(cliFlag(args, "--output-zip"), `tx:tax:${pid}`);
      return fakeTransformReport(pinalMeta("tax", env));
    }
    if (args[0] === "validate") return validateOk();
    throw Error("Unexpected CLI args: " + args.join(" "));
  };

  const { c, h } = await setupSharedNode(
    root,
    "pinal",
    taxOnlyCounty(listPath, 10),
    cli,
  );
  await advanceSource(h, c, taxOnlyPlan, "assessor");
  await drainAll(h);

  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
  const work1 = await listWork(h, dsKey, "tax");
  const [tempArcId, unkArcId] = work1.items.map((i) => i.archiveId);
  assert.equal(attempts.get("P-TEMP"), 1);
  assert.equal(attempts.get("P-UNKNOWN"), 1);
  const taxCid = transformConsumerId("parcel_detail", "tax");
  const tempC1 = (await archiveStatus(h, tempArcId)).consumers[taxCid];
  const unkC1 = (await archiveStatus(h, unkArcId)).consumers[taxCid];
  assert.equal(tempC1.reason, "TEMPORARY_UNAVAILABLE");
  assert.equal(tempC1.unknownAttempts ?? 0, 0);
  assert.equal(unkC1.reason, undefined);
  assert.equal(unkC1.unknownAttempts, 1);

  await stepDelayed(h, 1000);
  assert.equal(attempts.get("P-TEMP"), 2);
  assert.equal(attempts.get("P-UNKNOWN"), 2);

  await stepDelayed(h, 2000);
  assert.equal(attempts.get("P-TEMP"), 3);
  assert.equal(attempts.get("P-UNKNOWN"), 3);

  const unkArc3 = await archiveStatus(h, unkArcId);
  const unkConsumer =
    unkArc3.consumers[transformConsumerId("parcel_detail", "tax")];
  assert.equal(unkConsumer.status, "rejected");
  assert.equal(unkConsumer.reason, "RETRY_EXHAUSTED");
  assert.equal(unkConsumer.unknownAttempts, 3);
  assert.match(unkConsumer.lastError ?? "", /skip is not a function/);
  assert.equal(unkArc3.cleanupEligible, false);

  await stepDelayed(h, 4000);
  assert.equal(attempts.get("P-TEMP"), 4);
  assert.equal(attempts.get("P-UNKNOWN"), 3);

  await stepDelayed(h, 8000);
  assert.equal(attempts.get("P-TEMP"), 5);
  assert.equal(attempts.get("P-UNKNOWN"), 3);

  const dsFinal = await trackerStatus(h, dsKey);
  assert.equal(dsFinal.counts.transforms.tax.completed, 1);
  assert.equal(dsFinal.counts.transforms.tax.rejected, 1);
  assert.equal(dsFinal.counts.transforms.tax.failed, 0);

  const rejPage = await listWork(h, dsKey, "tax", ["rejected"]);
  assert.equal(rejPage.items[0].archiveId, unkArcId);

  const twStatus = await workerStatus(h, "04021", "parcel_detail", "tax");
  assert.equal(twStatus.pendingRetries, 0);
  assert.equal(twStatus.nextRetryAt, undefined);
  assert.equal(fetches, 2);
});

test("unknown errors in retry overflow (> 50 failures) enforce durable 3-attempt limit per record while tracked retryables keep retrying", async (t) => {
  const root = await tmpRoot(t, "outcome-overflow-");
  const total = 54;
  const rows = Array.from({ length: total }, (_, i) => `P-${i + 1}`);
  const listPath = join(root, "pinal.csv");
  await writeFile(listPath, ["parcel_id", ...rows].join("\n") + "\n");

  let recoverRetryables = false;
  const attempts = new Map<string, number>();

  const cli: Cli = async (args, _timeout, env) => {
    if (args[0] === "prepare" && args[1] === "fetch")
      return handleFakeFetch(args, (row) => row);
    if (args[0] === "transform") {
      const inputZip = cliFlag(args, "--input-zip");
      const pid = (
        JSON.parse(await readFile(inputZip, "utf8")) as { parcel_id: string }
      ).parcel_id;
      const num = Number(pid.slice(2));
      attempts.set(pid, (attempts.get(pid) ?? 0) + 1);
      if (num <= 50 && !recoverRetryables) {
        return outcomeReport({
          inputZip,
          ...pinalMeta("tax", env),
          outcome: "retryable",
          reason: "TEMPORARY_UNAVAILABLE",
        });
      }
      if (num > 50)
        return {
          ok: false,
          report: { command: "transform", error: `unknown crash on ${pid}` },
        };
      await writeFile(cliFlag(args, "--output-zip"), `tx:tax:${pid}`);
      return fakeTransformReport(pinalMeta("tax", env));
    }
    if (args[0] === "validate") return validateOk();
    throw Error("Unexpected CLI args: " + args.join(" "));
  };

  const { c, h } = await setupSharedNode(
    root,
    "pinal",
    taxOnlyCounty(listPath, 100),
    cli,
  );
  await advanceSource(h, c, taxOnlyPlan, "assessor");
  await drainAll(h, { maxSteps: 200 });
  for (const row of rows) assert.equal(attempts.get(row), 1);

  await stepDelayed(h, 1000);
  for (const row of rows) assert.equal(attempts.get(row), 2);

  await stepDelayed(h, 2000);
  for (const row of rows) assert.equal(attempts.get(row), 3);

  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
  const dsMid = await trackerStatus(h, dsKey);
  assert.equal(dsMid.counts.transforms.tax.failed, 50);
  assert.equal(dsMid.counts.transforms.tax.rejected, 4);

  recoverRetryables = true;
  await stepDelayed(h, 4000);
  for (let i = 1; i <= 50; i++) assert.equal(attempts.get(`P-${i}`), 4);
  for (let i = 51; i <= 54; i++) assert.equal(attempts.get(`P-${i}`), 3);

  const dsDone = await trackerStatus(h, dsKey);
  assert.equal(dsDone.counts.transforms.tax.completed, 50);
  assert.equal(dsDone.counts.transforms.tax.rejected, 4);
  assert.equal(dsDone.counts.transforms.tax.failed, 0);

  const twDone = await workerStatus(h, "04021", "parcel_detail", "tax");
  assert.equal(twDone.pendingRetries, 0);
  assert.equal(twDone.nextRetryAt, undefined);
  assert.equal(twDone.lastError, undefined);

  // All-unknown overflow (>50 records all exhausting through overflow) must also
  // clear worker lastError once every record settles to RETRY_EXHAUSTED.
  const root2 = await tmpRoot(t, "outcome-overflow-all-unk-");
  const list2 = join(root2, "pinal.csv");
  const rows2 = Array.from({ length: 52 }, (_, i) => `U-${i + 1}`);
  await writeFile(list2, ["parcel_id", ...rows2].join("\n") + "\n");
  const allUnkCli: Cli = async (args) => {
    if (args[0] === "prepare" && args[1] === "fetch")
      return handleFakeFetch(args, (row) => row);
    if (args[0] === "transform")
      return { ok: false, report: { command: "transform", error: "crash" } };
    throw Error("Unexpected CLI args: " + args.join(" "));
  };
  const { c: c2, h: h2 } = await setupSharedNode(
    root2,
    "pinal",
    taxOnlyCounty(list2, 100),
    allUnkCli,
  );
  await advanceSource(h2, c2, taxOnlyPlan, "assessor");
  await drainAll(h2, { maxSteps: 200 });
  await stepDelayed(h2, 1000);
  await stepDelayed(h2, 2000);
  await stepDelayed(h2, 4000);
  const ds2 = await trackerStatus(h2, dsKey);
  assert.equal(ds2.counts.transforms.tax.rejected, 52);
  assert.equal(ds2.counts.transforms.tax.failed, 0);
  const tw2 = await workerStatus(h2, "04021", "parcel_detail", "tax");
  assert.equal(tw2.pendingRetries, 0);
  assert.equal(tw2.nextRetryAt, undefined);
  assert.equal(tw2.lastError, undefined);
});

test("blocked outcome pauses only that transform branch across new records, wakes, and reconcile while siblings continue and evidence stays retained", async (t) => {
  const root = await tmpRoot(t, "outcome-block-");
  const listPath = join(root, "pinal.csv");
  await writeFile(listPath, "parcel_id\nP-1\nP-2\n");

  const plan = pinalPlan(COMMIT_A);
  const salesAttempts: string[] = [];

  const cli: Cli = async (args, _timeout, env) => {
    if (args[0] === "prepare" && args.includes("--plan"))
      return { ok: true, report: pinalPlanReport(plan) };
    if (args[0] === "prepare" && args[1] === "fetch")
      return handleFakeFetch(args, (row) => row);
    if (args[0] === "transform") {
      const tid = cliFlag(args, "--transform");
      const inputZip = cliFlag(args, "--input-zip");
      const pid = (
        JSON.parse(await readFile(inputZip, "utf8")) as { parcel_id: string }
      ).parcel_id;
      if (tid === "sales_history") {
        salesAttempts.push(pid);
        return outcomeReport({
          inputZip,
          ...pinalMeta(tid, env),
          outcome: "blocked",
          reason: "INCOMPATIBLE_HANDLER",
        });
      }
      await writeFile(cliFlag(args, "--output-zip"), `tx:${tid}:${pid}`);
      return fakeTransformReport(pinalMeta(tid, env));
    }
    if (args[0] === "validate") return validateOk();
    throw Error("Unexpected CLI args: " + args.join(" "));
  };

  const { c, h } = await setupSharedNode(
    root,
    "pinal",
    { retryMs: 1000, ...pinalConfig(listPath, 10) },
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
  assert.deepEqual(salesAttempts, ["P-1"]);

  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
  const dsMid = await trackerStatus(h, dsKey);
  assert.equal(dsMid.counts.transforms.county.completed, 2);
  assert.equal(dsMid.counts.transforms.tax.completed, 2);
  assert.equal(dsMid.counts.transforms.sales_history.blocked, 1);
  assert.equal(dsMid.counts.transforms.sales_history.ready, 1);
  assert.equal(dsMid.counts.transforms.sales_history.completed, 0);

  const blockedPage = await listWork(h, dsKey, "sales_history", ["blocked"]);
  assert.equal(blockedPage.blocked, 1);
  assert.equal(blockedPage.items.length, 1);
  const blockedArcId = blockedPage.items[0].archiveId;

  const salesKey = transformWorkerKey(
    "04021",
    "parcel_detail",
    "sales_history",
    COMMIT_A,
  );
  const twBlocked = await workerStatus(
    h,
    "04021",
    "parcel_detail",
    "sales_history",
  );
  assert.equal(twBlocked.blocked?.reason, "INCOMPATIBLE_HANDLER");
  assert.equal(twBlocked.blocked?.archiveId, blockedArcId);
  assert.equal(typeof twBlocked.blocked?.blockedAt, "number");
  assert.equal(twBlocked.nextRetryAt, undefined);
  assert.equal(twBlocked.pendingRetries, 0);

  for (const item of (await listWork(h, dsKey, "sales_history")).items) {
    const arc = await archiveStatus(h, item.archiveId);
    assert.equal(arc.cleanupEligible, false);
    assert.deepEqual(arc.retainedBy, [
      transformConsumerId("parcel_detail", "sales_history"),
    ]);
  }
  assert.equal(
    (await archiveStatus(h, blockedArcId)).consumers[
      transformConsumerId("parcel_detail", "sales_history")
    ].reason,
    "INCOMPATIBLE_HANDLER",
  );

  // New parcel P-3: County & Tax continue; Sales History stays paused.
  await writeFile(listPath, "parcel_id\nP-1\nP-2\nP-3\n");
  await advanceSource(h, c, pinnedPlan, "assessor");
  await drainAll(h);
  assert.deepEqual(salesAttempts, ["P-1"]);

  const dsAfterNew = await trackerStatus(h, dsKey);
  assert.equal(dsAfterNew.counts.transforms.county.completed, 3);
  assert.equal(dsAfterNew.counts.transforms.tax.completed, 3);
  assert.equal(dsAfterNew.counts.transforms.sales_history.blocked, 1);
  assert.equal(dsAfterNew.counts.transforms.sales_history.ready, 2);

  h.advanceClock(61_000);
  h.sent.length = 0;
  await h.invoke("HarvestFleet", "studio", "reconcile");
  assert.equal(
    h.sent.filter((m) => m.to === "TransformWorker" && m.key === salesKey)
      .length,
    0,
  );
  assert.equal(await outputsCount(h, "04021", "County", COMMIT_A), 3);
  assert.equal(await outputsCount(h, "04021", "Tax", COMMIT_A), 3);
  assert.equal(await outputsCount(h, "04021", "Sales History", COMMIT_A), 0);

  // Recovery check: tracker-only blocked state still stops Tax on wake.
  await writeFile(listPath, "parcel_id\nP-1\nP-2\nP-3\nP-4\n");
  await advanceSource(h, c, pinnedPlan, "assessor");
  const taxReady = await listWork(h, dsKey, "tax", ["ready"]);
  await h.invoke("DatasetTracker", dsKey, "setTransformStatus", {
    archiveId: taxReady.items[0].archiveId,
    transformId: "tax",
    status: "blocked",
    reason: "MANUAL_HOLD",
  });
  await writeFile(listPath, "parcel_id\nP-1\nP-2\nP-3\nP-4\nP-5\n");
  await advanceSource(h, c, pinnedPlan, "assessor");
  await drainAll(h);
  const dsRecovery = await trackerStatus(h, dsKey);
  assert.equal(dsRecovery.counts.transforms.county.completed, 5);
  assert.equal(dsRecovery.counts.transforms.tax.completed, 3);
  assert.equal(dsRecovery.counts.transforms.tax.blocked, 1);
  assert.equal(dsRecovery.counts.transforms.tax.ready, 1);
});

test("fail-closed matrix: malformed, contradictory, spoofed, output-writing, or string-inferred outcomes are never trusted and exhaust at 3 unknown attempts", async (t) => {
  const validTaxTransform = async (args: string[], env?: NodeJS.ProcessEnv) => {
    await writeFile(cliFlag(args, "--output-zip"), "tx:tax:P-1");
    return fakeTransformReport(pinalMeta("tax", env));
  };

  const cases: {
    name: string;
    cli: (
      args: string[],
      env?: NodeJS.ProcessEnv,
    ) => Promise<{ ok: boolean; report: unknown }>;
  }[] = [
    {
      name: "exit 0 carrying outcome",
      cli: async (args, env) => {
        if (args[0] !== "transform") return validateOk();
        const inputZip = cliFlag(args, "--input-zip");
        await writeFile(cliFlag(args, "--output-zip"), "fake");
        return {
          ok: true,
          report: outcomeReport({
            inputZip,
            ...pinalMeta("tax", env),
            outcome: "skipped",
            reason: "NO_QUALIFYING_SALE",
          }).report,
        };
      },
    },
    {
      name: "exit 1 outcome alongside output_zip written on disk",
      cli: async (args, env) => {
        if (args[0] !== "transform") return validateOk();
        await writeFile(cliFlag(args, "--output-zip"), "unexpected-output");
        return outcomeReport({
          inputZip: cliFlag(args, "--input-zip"),
          ...pinalMeta("tax", env),
          outcome: "skipped",
          reason: "NO_QUALIFYING_SALE",
        });
      },
    },
    {
      name: "exit 1 outcome with files/error extra fields",
      cli: async (args, env) => {
        const base = outcomeReport({
          inputZip: cliFlag(args, "--input-zip"),
          ...pinalMeta("tax", env),
          outcome: "skipped",
          reason: "NO_QUALIFYING_SALE",
        });
        return { ...base, report: { ...base.report, files: [], error: null } };
      },
    },
    {
      name: "exit 1 outcome with wrong script commit provenance",
      cli: async (args) =>
        outcomeReport({
          inputZip: cliFlag(args, "--input-zip"),
          ...pinalMeta("tax"),
          commit: "b".repeat(40),
          outcome: "skipped",
          reason: "NO_QUALIFYING_SALE",
        }),
    },
    {
      name: "exit 1 outcome with wrong input_zip provenance",
      cli: async (_args, env) =>
        outcomeReport({
          inputZip: "/wrong/input.zip",
          ...pinalMeta("tax", env),
          outcome: "skipped",
          reason: "NO_QUALIFYING_SALE",
        }),
    },
    {
      name: "exit 1 outcome with invalid reason string (lowercase / PII)",
      cli: async (args, env) =>
        outcomeReport({
          inputZip: cliFlag(args, "--input-zip"),
          ...pinalMeta("tax", env),
          outcome: "rejected",
          reason: "missing address for John Doe",
        }),
    },
    {
      name: "exit 1 outcome with wrong script.repository",
      cli: async (args, env) => {
        const base = outcomeReport({
          inputZip: cliFlag(args, "--input-zip"),
          ...pinalMeta("tax", env),
          outcome: "skipped",
          reason: "NO_QUALIFYING_SALE",
        });
        return {
          ...base,
          report: {
            ...base.report,
            script: { ...base.report.script, repository: "other/config" },
          },
        };
      },
    },
    {
      name: "exit 1 outcome with missing script.repository",
      cli: async (args, env) => {
        const base = outcomeReport({
          inputZip: cliFlag(args, "--input-zip"),
          ...pinalMeta("tax", env),
          outcome: "skipped",
          reason: "NO_QUALIFYING_SALE",
        });
        const script = { ...base.report.script } as Record<string, unknown>;
        delete script.repository;
        return { ...base, report: { ...base.report, script } };
      },
    },
    {
      name: "exit 1 outcome with wrong script.path transform id",
      cli: async (args, env) => {
        const base = outcomeReport({
          inputZip: cliFlag(args, "--input-zip"),
          ...pinalMeta("tax", env),
          outcome: "skipped",
          reason: "NO_QUALIFYING_SALE",
        });
        return {
          ...base,
          report: {
            ...base.report,
            script: {
              ...base.report.script,
              path: "states/AZ/Pinal/transforms/other/handler.js",
            },
          },
        };
      },
    },
    {
      name: "exit 1 outcome with wrong script.path county casing",
      cli: async (args, env) => {
        const base = outcomeReport({
          inputZip: cliFlag(args, "--input-zip"),
          ...pinalMeta("tax", env),
          outcome: "skipped",
          reason: "NO_QUALIFYING_SALE",
        });
        return {
          ...base,
          report: {
            ...base.report,
            script: {
              ...base.report.script,
              path: "states/AZ/pinal/transforms/tax/handler.js",
            },
          },
        };
      },
    },
    {
      name: "exit 1 outcome with unexpected extra field in script provenance",
      cli: async (args, env) => {
        const base = outcomeReport({
          inputZip: cliFlag(args, "--input-zip"),
          ...pinalMeta("tax", env),
          outcome: "skipped",
          reason: "NO_QUALIFYING_SALE",
        });
        return {
          ...base,
          report: {
            ...base.report,
            script: { ...base.report.script, extra: "unexpected" },
          },
        };
      },
    },
    {
      name: "exit 1 outcome when lstat(outputZip) fails with non-ENOENT (ENOTDIR)",
      cli: async (args, env) => {
        const inputZip = cliFlag(args, "--input-zip");
        const workDir = dirname(cliFlag(args, "--output-zip"));
        await rm(workDir, { recursive: true, force: true });
        await writeFile(workDir, "not-a-directory");
        return outcomeReport({
          inputZip,
          ...pinalMeta("tax", env),
          outcome: "skipped",
          reason: "NO_QUALIFYING_SALE",
        });
      },
    },
    {
      name: "no string inference from error message containing outcome JSON",
      cli: async () => ({
        ok: false,
        report: {
          command: "transform",
          error:
            'Handler threw: {"outcome":"skipped","reason":"NO_QUALIFYING_SALE"}',
        },
      }),
    },
    {
      name: "validate contradiction: exit 1 valid:false with error_count:0",
      cli: async (args, env) =>
        args[0] === "transform"
          ? validTaxTransform(args, env)
          : {
              ok: false,
              report: {
                command: "validate",
                input: args[1],
                valid: false,
                data_groups: 1,
                error_count: 0,
              },
            },
    },
    {
      name: "validate contradiction: valid:false mixed with error field",
      cli: async (args, env) =>
        args[0] === "transform"
          ? validTaxTransform(args, env)
          : {
              ok: false,
              report: {
                command: "validate",
                input: args[1],
                valid: false,
                data_groups: 1,
                error_count: 1,
                error: "schema load failed",
              },
            },
    },
    {
      name: "validate contradiction: wrong input path",
      cli: async (args, env) =>
        args[0] === "transform"
          ? validTaxTransform(args, env)
          : {
              ok: false,
              report: {
                command: "validate",
                input: "/wrong/output.zip",
                valid: false,
                data_groups: 1,
                error_count: 1,
              },
            },
    },
  ];

  for (const tc of cases) {
    const root = await tmpRoot(t, "outcome-failclosed-");
    const listPath = join(root, "pinal.csv");
    await writeFile(listPath, "parcel_id\nP-1\n");
    let attempts = 0;

    const cli: Cli = async (args, _timeout, env) => {
      if (args[0] === "prepare" && args[1] === "fetch")
        return handleFakeFetch(args, (row) => row);
      if (args[0] === "transform") attempts++;
      return tc.cli(args, env);
    };

    const { c, h } = await setupSharedNode(
      root,
      "pinal",
      taxOnlyCounty(listPath, 1),
      cli,
    );
    await advanceSource(h, c, taxOnlyPlan, "assessor");
    await drainAll(h);

    const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
    const ds1 = await trackerStatus(h, dsKey);
    assert.equal(attempts, 1, tc.name);
    assert.equal(ds1.counts.transforms.tax.failed, 1, tc.name);
    assert.equal(ds1.counts.transforms.tax.skipped, 0, tc.name);
    assert.equal(ds1.counts.transforms.tax.rejected, 0, tc.name);
    assert.equal(ds1.counts.transforms.tax.blocked, 0, tc.name);
    assert.equal(ds1.counts.transforms.tax.completed, 0, tc.name);

    await stepDelayed(h, 1000);
    assert.equal(attempts, 2, tc.name);

    await stepDelayed(h, 2000);
    assert.equal(attempts, 3, tc.name);

    const ds3 = await trackerStatus(h, dsKey);
    assert.equal(ds3.counts.transforms.tax.rejected, 1, tc.name);
    assert.equal(ds3.counts.transforms.tax.failed, 0, tc.name);
    const rejArcId = (await listWork(h, dsKey, "tax", ["rejected"])).items[0]
      .archiveId;
    const rejArc = await archiveStatus(h, rejArcId);
    const rejConsumer =
      rejArc.consumers[transformConsumerId("parcel_detail", "tax")];
    assert.equal(rejConsumer.reason, "RETRY_EXHAUSTED", tc.name);
    assert.equal(rejArc.cleanupEligible, false, tc.name);
    assert.equal(
      h.sent.filter((m) => m.to === "InputCleanup").length,
      0,
      tc.name,
    );
    assert.doesNotMatch(rejConsumer.lastError ?? "", /John Doe/, tc.name);
    const tw = await workerStatus(h, "04021", "parcel_detail", "tax");
    assert.doesNotMatch(tw?.lastError ?? "", /John Doe/, tc.name);
    assert.equal(await outputsCount(h, "04021", "Tax", COMMIT_A), 0, tc.name);
  }

  // InputArchive itself must never echo invalid arbitrary reason payloads in errors.
  {
    const root = await tmpRoot(t, "outcome-reason-noecho-");
    const listPath = join(root, "pinal.csv");
    await writeFile(listPath, "parcel_id\nP-1\n");
    const { c, h } = await setupSharedNode(
      root,
      "pinal",
      taxOnlyCounty(listPath, 1),
      async (args) => handleFakeFetch(args, (row) => row),
    );
    await advanceSource(h, c, taxOnlyPlan, "assessor");
    const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
    const arcId = (await listWork(h, dsKey, "tax")).items[0].archiveId;
    await assert.rejects(
      () =>
        h.invoke("InputArchive", arcId, "setConsumerStatus", {
          consumerId: transformConsumerId("parcel_detail", "tax"),
          status: "rejected",
          reason: "secret SSN 123-45-6789 for Jane Doe",
        }),
      (err: unknown) => {
        const msg = err instanceof Error ? err.message : String(err);
        assert.doesNotMatch(msg, /123-45-6789|Jane Doe/);
        return true;
      },
    );
  }

  // Real subprocess check: elephantCli() throws if a CLI exits 2 with outcome JSON or validate valid:false.
  const subRoot = await tmpRoot(t, "outcome-exit2-");
  const badExitCli = join(subRoot, "exit2-cli.mjs");
  await writeFile(
    badExitCli,
    `#!${process.execPath}
const args = process.argv.slice(2).filter((a) => a !== "--json");
if (args[0] === "transform") {
  process.stdout.write(JSON.stringify({ command: "transform", mode: "handler", input_zip: "/x.zip", outcome: "skipped", reason: "NO_QUALIFYING_SALE", script: {} }));
  process.exit(2);
}
process.stdout.write(JSON.stringify({ command: "validate", valid: false, error_count: 1, data_groups: 1 }));
process.exit(2);
`,
  );
  await chmod(badExitCli, 0o755);
  const realExit2 = elephantCli(badExitCli);
  await assert.rejects(() => realExit2(["transform"]), /could not run/);
  await assert.rejects(() => realExit2(["validate"]), /could not run/);
});

test("manifest outcome provenance matches real CLI county directory spellings (San_Diego, DeKalb) and rejects spaces or wrong casing", () => {
  const sanDiegoPlan: CountyPlan = {
    version: 1,
    configCommit: COMMIT_A,
    state: "CA",
    county: "san-diego",
    scriptCounty: "san diego",
    fips: "06073",
    dataGroups: ["Tax"],
    sources: { assessor: { mode: "direct", host: "assessor.sd.example.org" } },
    datasets: { parcel_detail: { sources: ["assessor"] } },
    transforms: { tax: { dataset: "parcel_detail" } },
    publications: { Tax: ["tax"] },
  };
  const dekalbPlan: CountyPlan = {
    ...sanDiegoPlan,
    state: "GA",
    county: "dekalb",
    scriptCounty: "dekalb",
    fips: "13089",
  };
  const sdReport = outcomeReport({
    inputZip: "/tmp/in.zip",
    transform: "tax",
    dataset: "parcel_detail",
    dataGroup: "Tax",
    state: "CA",
    county: "San_Diego",
    commit: COMMIT_A,
    outcome: "skipped",
    reason: "NO_QUALIFYING_SALE",
  }).report;
  assert.deepEqual(
    validateTransformOutcomeReport(
      sdReport,
      sanDiegoPlan,
      "parcel_detail",
      "tax",
      "Tax",
      "/tmp/in.zip",
    ),
    { outcome: "skipped", reason: "NO_QUALIFYING_SALE" },
  );
  const dkReport = outcomeReport({
    inputZip: "/tmp/in.zip",
    transform: "tax",
    dataset: "parcel_detail",
    dataGroup: "Tax",
    state: "GA",
    county: "DeKalb",
    commit: COMMIT_A,
    outcome: "rejected",
    reason: "NO_HOUSE_NUMBER",
  }).report;
  assert.deepEqual(
    validateTransformOutcomeReport(
      dkReport,
      dekalbPlan,
      "parcel_detail",
      "tax",
      "Tax",
      "/tmp/in.zip",
    ),
    { outcome: "rejected", reason: "NO_HOUSE_NUMBER" },
  );
  for (const badCounty of ["San Diego", "san_diego", "San-Diego"]) {
    const bad = outcomeReport({
      inputZip: "/tmp/in.zip",
      transform: "tax",
      dataset: "parcel_detail",
      dataGroup: "Tax",
      state: "CA",
      county: badCounty,
      commit: COMMIT_A,
      outcome: "skipped",
      reason: "NO_QUALIFYING_SALE",
    }).report;
    assert.throws(
      () =>
        validateTransformOutcomeReport(
          bad,
          sanDiegoPlan,
          "parcel_detail",
          "tax",
          "Tax",
          "/tmp/in.zip",
        ),
      badCounty,
    );
  }
});

test("owner or generation change during or right after CLI aborts stale skip, reject, validation rejection, block, retryable, and exhaustion, leaving work recoverable", async (t) => {
  type StaleMode =
    | "skipped"
    | "rejected"
    | "validation_rejected"
    | "blocked"
    | "retryable"
    | "exhaustion"
    | "post_run_live_owner";

  const modes: StaleMode[] = [
    "skipped",
    "rejected",
    "validation_rejected",
    "blocked",
    "retryable",
    "exhaustion",
    "post_run_live_owner",
  ];

  for (const mode of modes) {
    const root = await tmpRoot(t, `outcome-stale-${mode}-`);
    const listPath = join(root, "pinal.csv");
    await writeFile(listPath, "parcel_id\nP-1\n");
    let ownerFilePath = "";
    let liveGeneration = 1;
    let liveOwner = "studio";
    let staleTriggered = false;
    let transformCalls = 0;

    const triggerStale = async () => {
      staleTriggered = true;
      if (mode === "post_run_live_owner") {
        liveOwner = "other-node";
        liveGeneration = 2;
      } else {
        await writeOwner(ownerFilePath, "other-node", 2);
      }
    };

    const cli: Cli = async (args, _timeout, env) => {
      if (args[0] === "prepare" && args[1] === "fetch")
        return handleFakeFetch(args, (row) => row);
      if (args[0] === "transform") {
        transformCalls++;
        if (staleTriggered) {
          await writeFile(cliFlag(args, "--output-zip"), "tx:tax:recovered");
          return fakeTransformReport(pinalMeta("tax", env));
        }
        if (mode === "exhaustion") {
          if (transformCalls < 3) {
            return {
              ok: false,
              report: { command: "transform", error: "unclassified boom" },
            };
          }
          await triggerStale();
          return {
            ok: false,
            report: { command: "transform", error: "unclassified boom" },
          };
        }
        if (mode === "validation_rejected") {
          await writeFile(cliFlag(args, "--output-zip"), "tx:tax:invalid");
          return fakeTransformReport(pinalMeta("tax", env));
        }
        if (mode === "post_run_live_owner") {
          return outcomeReport({
            inputZip: cliFlag(args, "--input-zip"),
            ...pinalMeta("tax", env),
            outcome: "skipped",
            reason: "NO_QUALIFYING_SALE",
          });
        }
        await triggerStale();
        return outcomeReport({
          inputZip: cliFlag(args, "--input-zip"),
          ...pinalMeta("tax", env),
          outcome: mode,
          reason: "CONTROLLED_STALE",
        });
      }
      if (args[0] === "validate") {
        if (!staleTriggered && mode === "validation_rejected") {
          await triggerStale();
          return {
            ok: false,
            report: {
              command: "validate",
              input: args[1],
              valid: false,
              error_count: 1,
              data_groups: 1,
            },
          };
        }
        return validateOk();
      }
      throw Error("Unexpected CLI args: " + args.join(" "));
    };

    const countyCfg = taxOnlyCounty(listPath, 1);
    const { c, h, ownerFile, cfg } = await setupSharedNode(
      root,
      "pinal",
      countyCfg,
      cli,
      mode === "post_run_live_owner"
        ? {
            afterRun: async (svc, _key, name) => {
              if (
                svc === "TransformWorker" &&
                name === "transform-validate-commit" &&
                !staleTriggered
              )
                await triggerStale();
            },
          }
        : undefined,
      undefined,
      async () => ({
        ...cfg,
        counties: {
          ...cfg.counties,
          pinal: {
            ...cfg.counties.pinal,
            owner: liveOwner,
            generation: liveGeneration,
          },
        },
      }),
    );
    ownerFilePath = ownerFile;

    await advanceSource(h, c, taxOnlyPlan, "assessor");
    await drainAll(h);
    if (mode === "exhaustion") {
      await stepDelayed(h, 1000);
      await stepDelayed(h, 2000);
    }

    assert.equal(staleTriggered, true, mode);
    const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
    const work = await listWork(h, dsKey, "tax");
    assert.equal(work.items.length, 1, mode);
    assert.equal(work.items[0].status, "running", mode);

    const arc = await archiveStatus(h, work.items[0].archiveId);
    assert.equal(arc.cleanupEligible, false, mode);
    assert.equal(h.sent.filter((m) => m.to === "InputCleanup").length, 0, mode);
    const consumer = arc.consumers[transformConsumerId("parcel_detail", "tax")];
    assert.equal(consumer.status, "running", mode);
    if (mode === "exhaustion") assert.equal(consumer.unknownAttempts, 2, mode);

    const tw = await workerStatus(h, "04021", "parcel_detail", "tax");
    assert.equal(tw?.blocked, undefined, mode);

    // Restore ownership and confirm the stale running item is fully recoverable.
    if (mode === "post_run_live_owner") {
      liveOwner = "studio";
      liveGeneration = 1;
    } else {
      await writeOwner(ownerFile, "studio", 1);
    }
    await wakeTransform(h, c, taxOnlyPlan, "parcel_detail", "tax", "Tax");
    await drainAll(h);

    const dsDone = await trackerStatus(h, dsKey);
    assert.equal(dsDone.counts.transforms.tax.completed, 1, mode);
    assert.equal(await outputsCount(h, "04021", "Tax", COMMIT_A), 1, mode);
  }
});

test("narrow structured temporary infrastructure signals retry past 3 with backoff and respect throttle metadata, while string-only lookalikes and non-transient codes quarantine at 3", async (t) => {
  const transientCases: {
    name: string;
    makeError: () => Error;
    minDelayMs?: number;
  }[] = [
    {
      name: "OS EAGAIN",
      makeError: () =>
        Object.assign(Error("resource busy"), { code: "EAGAIN" }),
    },
    {
      name: "OS ETIMEDOUT",
      makeError: () =>
        Object.assign(Error("connect timed out"), { code: "ETIMEDOUT" }),
    },
    {
      name: "OS ECONNRESET",
      makeError: () =>
        Object.assign(Error("socket hang up"), { code: "ECONNRESET" }),
    },
    {
      name: "OS EAI_AGAIN",
      makeError: () =>
        Object.assign(Error("dns lookup retry"), { code: "EAI_AGAIN" }),
    },
    {
      name: "wrapped cause EAGAIN",
      makeError: () =>
        new Error("cli could not run", {
          cause: Object.assign(Error("spawn EAGAIN"), { code: "EAGAIN" }),
        }),
    },
    {
      name: "AWS SDK $retryable throttle + Retry-After header",
      makeError: () =>
        Object.assign(Error("SlowDown"), {
          $retryable: { throttling: true },
          $metadata: {
            httpStatusCode: 503,
            httpHeaders: { "retry-after": "15" },
          },
        }),
      minDelayMs: 15000,
    },
    {
      name: "structured HTTP 429 metadata",
      makeError: () =>
        Object.assign(Error("TooManyRequests"), {
          $metadata: { httpStatusCode: 429 },
          retryAfterSeconds: 10,
        }),
      minDelayMs: 10000,
    },
  ];

  for (const tc of transientCases) {
    const root = await tmpRoot(t, "outcome-transient-");
    const listPath = join(root, "pinal.csv");
    await writeFile(listPath, "parcel_id\nP-1\n");
    let calls = 0;

    const cli: Cli = async (args, _timeout, env) => {
      if (args[0] === "prepare" && args[1] === "fetch")
        return handleFakeFetch(args, (row) => row);
      if (args[0] === "validate") return validateOk();
      calls++;
      if (calls < 5) throw tc.makeError();
      await writeFile(cliFlag(args, "--output-zip"), "tx:tax:P-1");
      return fakeTransformReport(pinalMeta("tax", env));
    };

    const { c, h } = await setupSharedNode(
      root,
      "pinal",
      taxOnlyCounty(listPath, 1),
      cli,
    );
    await advanceSource(h, c, taxOnlyPlan, "assessor");
    await drainAll(h);
    assert.equal(calls, 1, tc.name);

    if (tc.minDelayMs) {
      const delayed = h.sent.find(
        (m) => m.to === "TransformWorker" && typeof m.delayMs === "number",
      );
      assert.ok(
        (delayed?.delayMs ?? 0) >= tc.minDelayMs,
        `${tc.name}: expected delay >= ${tc.minDelayMs}, got ${delayed?.delayMs}`,
      );
    }

    for (let i = 0; i < 4; i++) {
      const next = h.sent.find(
        (m) => m.to === "TransformWorker" && typeof m.delayMs === "number",
      );
      await stepDelayed(h, next?.delayMs ?? 86400100);
    }

    const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
    const work = await listWork(h, dsKey, "tax");
    assert.equal(calls, 5, tc.name);
    assert.equal(work.items[0].status, "completed", tc.name);
    const arc = await archiveStatus(h, work.items[0].archiveId);
    assert.equal(
      arc.consumers[transformConsumerId("parcel_detail", "tax")]
        .unknownAttempts ?? 0,
      0,
      tc.name,
    );
  }

  // String-only lookalikes and non-transient errno codes must NOT bypass the 3-attempt unknown cap.
  const nonTransientCases: { name: string; makeError: () => Error }[] = [
    {
      name: "string-only EAGAIN/ETIMEDOUT/429 message without structured signal",
      makeError: () =>
        Error("EAGAIN ETIMEDOUT ECONNRESET HTTP 429 temporary retryable"),
    },
    {
      name: "non-transient ENOENT code",
      makeError: () => Object.assign(Error("missing bin"), { code: "ENOENT" }),
    },
    {
      name: "non-transient EINVAL code",
      makeError: () => Object.assign(Error("invalid arg"), { code: "EINVAL" }),
    },
  ];

  for (const tc of nonTransientCases) {
    const root = await tmpRoot(t, "outcome-nontransient-");
    const listPath = join(root, "pinal.csv");
    await writeFile(listPath, "parcel_id\nP-1\n");
    let calls = 0;
    const cli: Cli = async (args) => {
      if (args[0] === "prepare" && args[1] === "fetch")
        return handleFakeFetch(args, (row) => row);
      calls++;
      throw tc.makeError();
    };
    const { c, h } = await setupSharedNode(
      root,
      "pinal",
      taxOnlyCounty(listPath, 1),
      cli,
    );
    await advanceSource(h, c, taxOnlyPlan, "assessor");
    await drainAll(h);
    await stepDelayed(h, 1000);
    await stepDelayed(h, 2000);

    const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
    const work = await listWork(h, dsKey, "tax");
    assert.equal(calls, 3, tc.name);
    assert.equal(work.items[0].status, "rejected", tc.name);
    const arc = await archiveStatus(h, work.items[0].archiveId);
    const consumer = arc.consumers[transformConsumerId("parcel_detail", "tax")];
    assert.equal(consumer.reason, "RETRY_EXHAUSTED", tc.name);
    assert.equal(consumer.unknownAttempts, 3, tc.name);
  }

  // Real elephantCli adapter preserves typed OS error code + cause on spawn failure,
  // and does not attach a string code on numeric exit code 2.
  const subRoot = await tmpRoot(t, "outcome-cli-codes-");
  const missingCli = elephantCli(join(subRoot, "does-not-exist-elephant-cli"));
  await assert.rejects(
    () => missingCli(["transform"]),
    (err: unknown) => {
      const e = err as NodeJS.ErrnoException & {
        cause?: NodeJS.ErrnoException;
      };
      assert.equal(e.code, "ENOENT");
      assert.equal(e.cause?.code, "ENOENT");
      return true;
    },
  );
  const exit2Script = join(subRoot, "exit2.mjs");
  await writeFile(exit2Script, `#!${process.execPath}\nprocess.exit(2);\n`);
  await chmod(exit2Script, 0o755);
  await assert.rejects(
    () => elephantCli(exit2Script)(["transform"]),
    (err: unknown) => {
      const e = err as NodeJS.ErrnoException;
      assert.equal(e.code, undefined);
      return true;
    },
  );
});

test("older persisted DatasetTracker counts without skipped/rejected/blocked normalize cleanly across transitions", async () => {
  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
  const arcId = "s-" + "1".repeat(64);
  const store = new Map<string, unknown>([
    [
      "meta",
      {
        county: {
          state: "AZ",
          county: "Pinal",
          scriptCounty: "pinal",
          fips: "04021",
        },
        datasetId: "parcel_detail",
        configCommit: COMMIT_A,
        sources: ["assessor"],
        transforms: [{ transformId: "tax", publicationGroup: "Tax" }],
      },
    ],
    [
      "counts",
      {
        readyRecords: 1,
        transforms: { tax: { ready: 0, running: 0, failed: 1, completed: 0 } },
      },
    ],
    ["rec:0", arcId],
    ["recState:" + arcId, { tax: "failed" }],
  ]);
  const ctx = {
    key: dsKey,
    get: async (k: string) => structuredClone(store.get(k) ?? null),
    set: (k: string, v: unknown) => store.set(k, structuredClone(v)),
    clear: (k: string) => store.delete(k),
    date: { now: async () => Date.now() },
    objectClient: (def: { name: string }) =>
      def.name === inputArchive.name
        ? { setConsumerStatus: async () => ({}) }
        : undefined,
  };
  const handlers = (
    datasetTracker as unknown as {
      object: Record<string, (c: unknown, input?: unknown) => Promise<unknown>>;
    }
  ).object;

  assert.deepEqual(
    ((await handlers.status(ctx)) as DatasetTrackerStatus).counts.transforms
      .tax,
    {
      ready: 0,
      running: 0,
      failed: 1,
      completed: 0,
      skipped: 0,
      rejected: 0,
      blocked: 0,
    },
  );
  await handlers.setTransformStatus(ctx, {
    archiveId: arcId,
    transformId: "tax",
    status: "skipped",
    reason: "NO_QUALIFYING_SALE",
  });
  assert.deepEqual(
    ((await handlers.status(ctx)) as DatasetTrackerStatus).counts.transforms
      .tax,
    {
      ready: 0,
      running: 0,
      failed: 0,
      completed: 0,
      skipped: 1,
      rejected: 0,
      blocked: 0,
    },
  );
});

function cliSupportsOutcomes(binary: string): boolean {
  const help = execFileSync(binary, ["transform", "--help"], {
    encoding: "utf8",
    timeout: 10000,
  });
  return help.includes("Manifest transform outcomes");
}

const restateBin = process.env.RESTATE_SERVER;
const smokeCliBin = process.env.ELEPHANT_CLI_BIN;
const smokeSchemaDir = process.env.ELEPHANT_SCHEMA_CACHE_DIR;
const smokeHasOutcomes = smokeCliBin ? cliSupportsOutcomes(smokeCliBin) : false;
const legacyCliBin =
  process.env.ELEPHANT_LEGACY_CLI_BIN ??
  (smokeCliBin && !smokeHasOutcomes ? smokeCliBin : undefined);
const outcomesCliBin =
  process.env.ELEPHANT_OUTCOMES_CLI_BIN ??
  (smokeCliBin && smokeHasOutcomes ? smokeCliBin : undefined);

test(
  "real Restate end-to-end: skip releases reader for cleanup, reject and RETRY_EXHAUSTED retain archives, blocked pauses only its branch across reconcile",
  { skip: !restateBin, timeout: 60000 },
  async (t) => {
    const root = await tmpRoot(t, "outcome-restate-");
    const restateDir = await tmpRoot(t, "outcome-restate-srv-");
    const pinalList = join(root, "pinal.csv");
    const hillsList = join(root, "hills.csv");
    await writeFile(pinalList, "parcel_id\nP-SKIP\nP-REJECT\nP-EXHAUST\n");
    await writeFile(hillsList, "parcel_id\nH-1\nH-2\n");

    const cliScript = join(root, "fake-outcome-cli.mjs");
    const stateFile = join(root, "cli-counts.json");
    await writeFile(stateFile, JSON.stringify({}));
    await writeFile(
      cliScript,
      `#!${process.execPath}
import { createHash } from "node:crypto";
import { readFileSync, writeFileSync } from "node:fs";
const args = process.argv.slice(2).filter((a) => a !== "--json");
const flag = (k) => args[args.indexOf(k) + 1];
const sha = (s) => createHash("sha256").update(s).digest("hex");

if (args[0] === "prepare" && args.includes("--plan")) {
  const county = flag("--county");
  const isPinal = county.toLowerCase() === "pinal";
  process.stdout.write(JSON.stringify(isPinal ? {
    command: "prepare",
    operation: "plan",
    input: { state: "AZ", county, data_groups: ["County", "Tax", "Sales History"] },
    version: 1,
    config_commit: ${JSON.stringify(COMMIT_A)},
    sources: { assessor: { mode: "direct", host: "assessor.pinal.example.org" } },
    datasets: { parcel_detail: { sources: ["assessor"] } },
    transforms: {
      county: { dataset: "parcel_detail" },
      tax: { dataset: "parcel_detail" },
      sales_history: { dataset: "parcel_detail" },
    },
    publications: {
      County: ["county"],
      Tax: ["tax"],
      "Sales History": ["sales_history"],
    },
  } : {
    command: "prepare",
    operation: "plan",
    input: { state: "FL", county, data_groups: ["County", "Tax"] },
    version: 1,
    config_commit: ${JSON.stringify(COMMIT_A)},
    sources: { assessor: { mode: "direct", host: "assessor.hills.example.org" } },
    datasets: { parcel_detail: { sources: ["assessor"] } },
    transforms: {
      county: { dataset: "parcel_detail" },
      tax: { dataset: "parcel_detail" },
    },
    publications: { County: ["county"], Tax: ["tax"] },
  }));
  process.exit(0);
}

if (args[0] === "prepare" && args[1] === "fetch") {
  writeFileSync(flag("--output-zip"), readFileSync(flag("--input"), "utf8"));
  process.stdout.write(JSON.stringify({ command: "prepare", operation: "fetch" }));
  process.exit(0);
}

if (args[0] === "transform") {
  const tid = flag("--transform");
  const state = flag("--state");
  const county = flag("--county");
  const inputZip = flag("--input-zip");
  const pid = JSON.parse(readFileSync(inputZip, "utf8")).parcel_id;
  const counts = JSON.parse(readFileSync(${JSON.stringify(stateFile)}, "utf8"));
  const k = county + ":" + tid + ":" + pid;
  counts[k] = (counts[k] || 0) + 1;
  writeFileSync(${JSON.stringify(stateFile)}, JSON.stringify(counts));
  const group = tid === "county" ? "County" : tid === "tax" ? "Tax" : "Sales History";
  const countyDir = county.split(" ").map((w) => w[0].toUpperCase() + w.slice(1)).join("_");
  const script = {
    transform: tid,
    dataset: "parcel_detail",
    data_group: group,
    step: "transform",
    state,
    county: countyDir,
    repository: "elephant-xyz/cli-configurations",
    commit: process.env.ELEPHANT_CLI_CONFIGURATIONS_REF,
    path: "states/" + state + "/" + countyDir + "/transforms/" + tid + "/handler.js",
    sha256: sha(tid),
  };
  if (tid === "sales_history" && pid === "P-SKIP") {
    process.stdout.write(JSON.stringify({ command: "transform", mode: "handler", input_zip: inputZip, outcome: "skipped", reason: "NO_QUALIFYING_SALE", script }));
    process.exit(1);
  }
  if (tid === "sales_history" && pid === "P-REJECT") {
    process.stdout.write(JSON.stringify({ command: "transform", mode: "handler", input_zip: inputZip, outcome: "rejected", reason: "NO_HOUSE_NUMBER", script }));
    process.exit(1);
  }
  if (tid === "sales_history" && pid === "P-EXHAUST") {
    process.stdout.write(JSON.stringify({ command: "transform", error: "unclassified crash on P-EXHAUST --- stderr (tail) --- boom" }));
    process.exit(2);
  }
  if (county.toLowerCase() === "hillsborough" && tid === "county") {
    process.stdout.write(JSON.stringify({ command: "transform", mode: "handler", input_zip: inputZip, outcome: "blocked", reason: "INCOMPATIBLE_HANDLER", script }));
    process.exit(1);
  }
  writeFileSync(flag("--output-zip"), "tx:" + tid + ":" + pid);
  process.stdout.write(JSON.stringify({ command: "transform", mode: "handler", input_zip: inputZip, output_zip: flag("--output-zip"), script }));
  process.exit(0);
}

if (args[0] === "validate") {
  process.stdout.write(JSON.stringify({ command: "validate", input: args[1], valid: true, error_count: 0, data_groups: 1 }));
  process.exit(0);
}
process.exit(2);
`,
    );
    await chmod(cliScript, 0o755);

    const configPath = join(root, "config.yaml");
    await writeFile(
      configPath,
      JSON.stringify({
        nodeId: "testnode",
        storage: { provider: "filesystem", root },
        counties: {
          pinal: {
            enabled: true,
            owner: "testnode",
            retryMs: 1000,
            ...pinalConfig(pinalList, 10),
          },
          hillsborough: {
            enabled: true,
            owner: "testnode",
            retryMs: 1000,
            state: "FL",
            hosts: ["assessor.hills.example.org"],
            dataGroups: ["County", "Tax"],
            sources: { assessor: { list: hillsList, batchSize: 10, pacing } },
          },
        },
      }),
    );

    let app: Awaited<ReturnType<typeof start>> | undefined;
    t.after(async () => {
      await app?.close();
    });
    const { port, ingress, admin } = await startRestate(
      t,
      restateBin!,
      restateDir,
    );
    app = await start({
      config: configPath,
      admin,
      ingress,
      port: port + 3,
      interval: 150,
      serviceOptions: {
        root,
        resolve: async () => ({
          cli: elephantCli(cliScript),
          version: "2.11.0-test",
        }),
      },
    });

    const pinalDsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
    const hillsDsKey = datasetTrackerKey("12057", "parcel_detail", COMMIT_A);
    const getJson = async <T>(
      path: string,
      body?: unknown,
    ): Promise<T | null> => {
      const res = await fetch(ingress + path, {
        method: body === undefined ? "GET" : "POST",
        ...(body !== undefined
          ? {
              headers: { "content-type": "application/json" },
              body: JSON.stringify(body),
            }
          : {}),
        signal: AbortSignal.timeout(5000),
      });
      return res.ok ? ((await res.json()) as T) : null;
    };

    let converged = false;
    let pinalDs: DatasetTrackerStatus | null = null;
    let hillsDs: DatasetTrackerStatus | null = null;
    for (let i = 0; i < 150; i++) {
      [pinalDs, hillsDs] = await Promise.all([
        getJson<DatasetTrackerStatus>(`/DatasetTracker/${pinalDsKey}/status`),
        getJson<DatasetTrackerStatus>(`/DatasetTracker/${hillsDsKey}/status`),
      ]);
      if (
        pinalDs?.counts.transforms.county?.completed === 3 &&
        pinalDs?.counts.transforms.tax?.completed === 3 &&
        pinalDs?.counts.transforms.sales_history?.skipped === 1 &&
        pinalDs?.counts.transforms.sales_history?.rejected === 2 &&
        pinalDs?.counts.transforms.sales_history?.failed === 0 &&
        hillsDs?.counts.transforms.county?.blocked === 1 &&
        hillsDs?.counts.transforms.county?.ready === 1 &&
        hillsDs?.counts.transforms.tax?.completed === 2
      ) {
        converged = true;
        break;
      }
      await wait(100);
    }
    assert.equal(converged, true);

    const skippedWork = await getJson<TransformWorkPage>(
      `/DatasetTracker/${pinalDsKey}/listTransformWork`,
      { transformId: "sales_history", statuses: ["skipped"] },
    );
    const skipArcId = skippedWork!.items[0].archiveId;
    let skipDeleted = false;
    for (let i = 0; i < 50; i++) {
      const arc = await getJson<InputArchiveStatus>(
        `/InputArchive/${skipArcId}/status`,
      );
      if (arc?.cleanupEligible && arc.cleanup.phase === "deleted") {
        assert.equal(
          arc.consumers[transformConsumerId("parcel_detail", "sales_history")]
            .reason,
          "NO_QUALIFYING_SALE",
        );
        skipDeleted = true;
        break;
      }
      await wait(50);
    }
    assert.equal(skipDeleted, true);

    const rejectedWork = await getJson<TransformWorkPage>(
      `/DatasetTracker/${pinalDsKey}/listTransformWork`,
      { transformId: "sales_history", statuses: ["rejected"] },
    );
    const rejectedReasons: (string | undefined)[] = [];
    for (const item of rejectedWork!.items) {
      const arc = await getJson<InputArchiveStatus>(
        `/InputArchive/${item.archiveId}/status`,
      );
      assert.equal(arc?.cleanupEligible, false);
      assert.deepEqual(arc?.retainedBy, [
        transformConsumerId("parcel_detail", "sales_history"),
      ]);
      const consumer =
        arc!.consumers[transformConsumerId("parcel_detail", "sales_history")];
      rejectedReasons.push(consumer.reason);
      if (consumer.reason === "RETRY_EXHAUSTED") {
        assert.equal(consumer.unknownAttempts, 3);
        assert.match(
          consumer.lastError ?? "",
          /unclassified crash on P-EXHAUST/,
        );
      }
    }
    assert.deepEqual(rejectedReasons.sort(), [
      "NO_HOUSE_NUMBER",
      "RETRY_EXHAUSTED",
    ]);

    const hillsTw = await getJson<TransformWorkerStatus>(
      `/TransformWorker/${transformWorkerKey("12057", "parcel_detail", "county", COMMIT_A)}/status`,
    );
    assert.equal(hillsTw?.blocked?.reason, "INCOMPATIBLE_HANDLER");
    assert.equal(hillsTw?.nextRetryAt, undefined);

    await fetch(`${ingress}/HarvestFleet/testnode/reconcile`, {
      method: "POST",
    });
    await wait(300);
    const cliCounts = JSON.parse(await readFile(stateFile, "utf8")) as Record<
      string,
      number
    >;
    assert.equal(cliCounts["pinal:sales_history:P-SKIP"], 1);
    assert.equal(cliCounts["pinal:sales_history:P-REJECT"], 1);
    assert.equal(cliCounts["pinal:sales_history:P-EXHAUST"], 3);
    assert.equal(cliCounts["hillsborough:county:H-1"], 1);
    assert.equal(cliCounts["hillsborough:county:H-2"], undefined);

    assert.equal(
      (
        await getJson<PublicationHandoffPage>(
          `/PublicationHandoff/${publicationHandoffKey("04021", "Sales History")}/listOutputs`,
          { configCommit: COMMIT_A },
        )
      )?.total,
      0,
    );
    assert.equal(
      (
        await getJson<PublicationHandoffPage>(
          `/PublicationHandoff/${publicationHandoffKey("04021", "County")}/listOutputs`,
          { configCommit: COMMIT_A },
        )
      )?.total,
      3,
    );
    assert.equal(
      (
        await getJson<PublicationHandoffPage>(
          `/PublicationHandoff/${publicationHandoffKey("12057", "Tax")}/listOutputs`,
          { configCommit: COMMIT_A },
        )
      )?.total,
      2,
    );
  },
);

test(
  "real offline elephant-cli (legacy binary): genuine valid:false rejects with VALIDATION_FAILED, and handler calling missing skip() fails closed to RETRY_EXHAUSTED",
  { skip: !legacyCliBin || !smokeSchemaDir, timeout: 60000 },
  async (t) => {
    const root = await tmpRoot(t, "outcome-realcli-legacy-");
    const pin = "c7".repeat(20);
    const snap = join(root, ".elephant-cli", "cli-configurations", pin);
    const countyDir = join(snap, "states", "FL", "Duval");
    for (const sub of [
      "sources/roll/prepare",
      "transforms/invalid_doc",
      "transforms/legacy_skip",
    ])
      await mkdir(join(countyDir, sub), { recursive: true });
    await writeFile(join(snap, ".complete"), pin);
    await writeFile(join(snap, ".cache-version"), "2");
    await writeFile(
      join(countyDir, "manifest.yaml"),
      `version: 1
sources:
  roll: {mode: direct, host: roll.example.org}
datasets:
  parcels: {sources: [roll]}
transforms:
  invalid_doc: {dataset: parcels}
  legacy_skip: {dataset: parcels}
publications:
  County: [invalid_doc]
  "Sales History": [legacy_skip]
`,
    );
    await writeFile(
      join(countyDir, "sources/roll/prepare/handler.js"),
      `export function fetch(){ throw Error("offline test"); }`,
    );
    await writeFile(
      join(countyDir, "transforms/invalid_doc/handler.js"),
      `export async function handler({writeJson}) {
  await writeJson("property", {
    parcel_identifier: "0000060030R",
    property_type: "NotAValidPropertyType",
    property_legal_description_text: null,
  });
}`,
    );
    await writeFile(
      join(countyDir, "transforms/legacy_skip/handler.js"),
      `export async function handler({skip}) { return skip("NO_QUALIFYING_SALE"); }`,
    );

    const plan: CountyPlan = {
      version: 1,
      configCommit: pin,
      state: "FL",
      county: "duval",
      scriptCounty: "Duval",
      fips: "12031",
      dataGroups: ["County", "Sales History"],
      sources: { roll: { mode: "direct", host: "roll.example.org" } },
      datasets: { parcels: { sources: ["roll"] } },
      transforms: {
        invalid_doc: { dataset: "parcels" },
        legacy_skip: { dataset: "parcels" },
      },
      publications: {
        County: ["invalid_doc"],
        "Sales History": ["legacy_skip"],
      },
    };

    const listPath = join(root, "duval.csv");
    await writeFile(listPath, "parcel_id\n0000060030R\n");
    const realCli = elephantCli(legacyCliBin!);
    const smokeEnv: NodeJS.ProcessEnv = {
      HOME: root,
      ELEPHANT_CLI_CONFIGURATIONS: "",
      ELEPHANT_SCHEMA_CACHE_DIR: smokeSchemaDir!,
      ELEPHANT_OFFLINE: "1",
    };

    const transformCalls: Record<string, number> = {
      invalid_doc: 0,
      legacy_skip: 0,
    };
    const hybridCli: Cli = async (args, timeout, env) => {
      if (args[0] === "prepare" && args[1] === "fetch") {
        const z = new AdmZip();
        const cap = {
          name: "detail",
          path: "captures/detail.json",
          type: "json",
          request: { method: "GET", url: "https://roll.example.org/1" },
        };
        z.addFile(
          "captures.json",
          Buffer.from(JSON.stringify({ version: 2, captures: [cap] })),
        );
        z.addFile(
          cap.path,
          Buffer.from(JSON.stringify({ parcel_id: "0000060030R" })),
        );
        await writeFile(cliFlag(args, "--output-zip"), z.toBuffer());
        return { ok: true, report: { command: "prepare", operation: "fetch" } };
      }
      if (args[0] === "transform") {
        const tid = cliFlag(args, "--transform");
        transformCalls[tid] = (transformCalls[tid] ?? 0) + 1;
      }
      return realCli(args, timeout, { ...smokeEnv, ...env });
    };

    const { c, h } = await setupSharedNode(
      root,
      "duval",
      {
        retryMs: 1000,
        state: "FL",
        hosts: ["roll.example.org"],
        dataGroups: ["County", "Sales History"],
        publish: { enabled: false, timeoutMs: 60000 },
        sources: { roll: { list: listPath, batchSize: 1, pacing } },
      },
      hybridCli,
    );

    await advanceSource(h, c, plan, "roll");
    await drainAll(h);
    assert.equal(transformCalls.invalid_doc, 1);
    assert.equal(transformCalls.legacy_skip, 1);

    await stepDelayed(h, 1000);
    assert.equal(transformCalls.legacy_skip, 2);
    await stepDelayed(h, 2000);
    assert.equal(transformCalls.legacy_skip, 3);
    assert.equal(transformCalls.invalid_doc, 1);

    const dsKey = datasetTrackerKey("12031", "parcels", pin);
    const ds = await trackerStatus(h, dsKey);
    assert.equal(ds.counts.transforms.invalid_doc.rejected, 1);
    assert.equal(ds.counts.transforms.invalid_doc.failed, 0);
    assert.equal(ds.counts.transforms.legacy_skip.rejected, 1);
    assert.equal(ds.counts.transforms.legacy_skip.skipped, 0);
    assert.equal(ds.counts.transforms.legacy_skip.failed, 0);

    const invPage = await listWork(h, dsKey, "invalid_doc", ["rejected"]);
    const legPage = await listWork(h, dsKey, "legacy_skip", ["rejected"]);
    assert.equal(invPage.items.length, 1);
    assert.equal(legPage.items.length, 1);

    const arc = await archiveStatus(h, invPage.items[0].archiveId);
    assert.equal(arc.cleanupEligible, false);
    assert.equal(
      arc.consumers[transformConsumerId("parcels", "invalid_doc")].reason,
      "VALIDATION_FAILED",
    );
    assert.equal(
      arc.consumers[transformConsumerId("parcels", "legacy_skip")].reason,
      "RETRY_EXHAUSTED",
    );
    assert.equal(
      arc.consumers[transformConsumerId("parcels", "legacy_skip")]
        .unknownAttempts,
      3,
    );
    assert.match(
      arc.consumers[transformConsumerId("parcels", "legacy_skip")].lastError ??
        "",
      /not a function/i,
    );
    assert.equal(await outputsCount(h, "12031", "County", pin), 0);
    assert.equal(await outputsCount(h, "12031", "Sales History", pin), 0);
  },
);

async function writeRealOutcomeManifestFixture(root: string, pin: string) {
  const snap = join(root, ".elephant-cli", "cli-configurations", pin);
  const countyDir = join(snap, "states", "FL", "Duval");
  for (const sub of [
    "sources/roll/prepare",
    "transforms/property",
    "transforms/sales",
    "transforms/blocked_tax",
  ])
    await mkdir(join(countyDir, sub), { recursive: true });
  await writeFile(join(snap, ".complete"), pin);
  await writeFile(join(snap, ".cache-version"), "2");
  await writeFile(
    join(countyDir, "manifest.yaml"),
    `version: 1
sources:
  roll: {mode: direct, host: roll.example.org}
datasets:
  parcels: {sources: [roll]}
transforms:
  property: {dataset: parcels}
  sales: {dataset: parcels}
  blocked_tax: {dataset: parcels}
publications:
  County: [property]
  "Sales History": [sales]
  Tax: [blocked_tax]
`,
  );
  await writeFile(
    join(countyDir, "sources/roll/prepare/handler.js"),
    `export function fetch(){ throw Error("offline test"); }`,
  );
  await writeFile(
    join(countyDir, "transforms/property/handler.js"),
    `export async function handler({map,writeJson,writeRelationship}) {
  const pid = map("detail", ["parcel_id"], { entity: "property", field: "parcel_identifier" });
  if (pid === "P-INVALID") {
    await writeJson("property", {
      parcel_identifier: pid,
      property_type: "NotAValidPropertyType",
      property_legal_description_text: null,
    });
    return;
  }
  await writeJson("property", {
    parcel_identifier: pid,
    property_type: "LandParcel",
    property_legal_description_text: null,
  });
  await writeJson("address", {
    county_name: "Duval",
    country_code: "US",
    state_code: "FL",
    street_number: "100",
    street_pre_directional_text: null,
    street_name: "MAIN",
    street_suffix_type: "St",
    street_post_directional_text: null,
    unit_identifier: null,
    city_name: "JACKSONVILLE",
    postal_code: "32202",
    plus_four_postal_code: null,
    route_number: null,
  });
  await writeJson("location", {
    section: "11",
    township: "2S",
    range: "26E",
    block: null,
    lot: null,
  });
  await writeRelationship({ type: "property_has_address", from: "property", to: "address", name: "relationship_property_address" });
  await writeRelationship({ type: "property_has_location", from: "property", to: "location", name: "relationship_property_location" });
}`,
  );
  await writeFile(
    join(countyDir, "transforms/sales/handler.js"),
    `export async function handler({readCapture,writeJson,skip,reject,retry}) {
  const pid = JSON.parse(await readCapture("detail")).parcel_id;
  if (pid === "P-SKIP" || pid === "P-INVALID") return skip("NO_QUALIFYING_SALE");
  if (pid === "P-REJECT") return reject("NO_HOUSE_NUMBER");
  if (pid === "P-RETRY") return retry("TEMPORARY_UNAVAILABLE");
  if (pid === "P-MISUSE") {
    await writeJson("property", {
      parcel_identifier: pid,
      property_type: "LandParcel",
      property_legal_description_text: null,
    });
    return skip("NO_QUALIFYING_SALE");
  }
  return skip("NO_QUALIFYING_SALE");
}`,
  );
  await writeFile(
    join(countyDir, "transforms/blocked_tax/handler.js"),
    `export async function handler({block}) {
  return block("INCOMPATIBLE_HANDLER");
}`,
  );
}

function buildPreparedCaptureZip(parcelId: string): Buffer {
  const z = new AdmZip();
  const cap = {
    name: "detail",
    path: "captures/detail.json",
    type: "json",
    request: { method: "GET", url: `https://roll.example.org/${parcelId}` },
  };
  z.addFile(
    "captures.json",
    Buffer.from(JSON.stringify({ version: 2, captures: [cap] })),
  );
  z.addFile(cap.path, Buffer.from(JSON.stringify({ parcel_id: parcelId })));
  return z.toBuffer();
}

test(
  "real offline elephant-cli (outcomes binary): structured skip, reject, block, retry, VALIDATION_FAILED, and mixed-write misuse fail closed end-to-end",
  { skip: !outcomesCliBin || !smokeSchemaDir, timeout: 60000 },
  async (t) => {
    const root = await tmpRoot(t, "outcome-realcli-new-");
    const pin = "d8".repeat(20);
    await writeRealOutcomeManifestFixture(root, pin);

    const realCli = elephantCli(outcomesCliBin!);
    const smokeEnv: NodeJS.ProcessEnv = {
      HOME: root,
      ELEPHANT_CLI_CONFIGURATIONS: "",
      ELEPHANT_SCHEMA_CACHE_DIR: smokeSchemaDir!,
      ELEPHANT_OFFLINE: "1",
    };

    const planRes = await realCli(
      [
        "prepare",
        "--plan",
        "--offline",
        "--state",
        "FL",
        "--county",
        "Duval",
        "--data-group",
        "County",
        "--data-group",
        "Sales History",
      ],
      60000,
      { ...smokeEnv, ELEPHANT_CLI_CONFIGURATIONS_REF: pin },
    );
    assert.equal(planRes.ok, true);
    const pr = planRes.report as {
      config_commit: string;
      sources: CountyPlan["sources"];
      datasets: CountyPlan["datasets"];
      transforms: CountyPlan["transforms"];
      publications: CountyPlan["publications"];
    };
    const plan: CountyPlan = {
      version: 1,
      configCommit: pr.config_commit,
      state: "FL",
      county: "duval",
      scriptCounty: "duval",
      fips: "12031",
      dataGroups: ["County", "Sales History"],
      sources: pr.sources,
      datasets: pr.datasets,
      transforms: pr.transforms,
      publications: pr.publications,
    };

    const listPath = join(root, "duval.csv");
    await writeFile(
      listPath,
      "parcel_id\nP-SKIP\nP-REJECT\nP-RETRY\nP-MISUSE\nP-INVALID\n",
    );

    const calls = new Map<string, number>();
    const hybridCli: Cli = async (args, timeout, env) => {
      if (args[0] === "prepare" && args[1] === "fetch") {
        const row = JSON.parse(
          await readFile(cliFlag(args, "--input"), "utf8"),
        ) as { parcel_id: string };
        await writeFile(
          cliFlag(args, "--output-zip"),
          buildPreparedCaptureZip(row.parcel_id),
        );
        return { ok: true, report: { command: "prepare", operation: "fetch" } };
      }
      if (args[0] === "transform") {
        const tid = cliFlag(args, "--transform");
        const zip = new AdmZip(cliFlag(args, "--input-zip"));
        const pid = (
          JSON.parse(zip.readAsText("captures/detail.json")) as {
            parcel_id: string;
          }
        ).parcel_id;
        const k = `${tid}:${pid}`;
        calls.set(k, (calls.get(k) ?? 0) + 1);
      }
      return realCli(args, timeout, { ...smokeEnv, ...env });
    };

    const { c, h } = await setupSharedNode(
      root,
      "duval",
      {
        retryMs: 1000,
        state: "FL",
        hosts: ["roll.example.org"],
        dataGroups: ["County", "Sales History"],
        publish: { enabled: false, timeoutMs: 60000 },
        sources: { roll: { list: listPath, batchSize: 10, pacing } },
      },
      hybridCli,
    );

    await advanceSource(h, c, plan, "roll");
    await drainAll(h);
    // Advance retry backoff past 3 attempts so P-MISUSE exhausts at 3 while P-RETRY keeps retrying past 3.
    await stepDelayed(h, 1000);
    await stepDelayed(h, 2000);
    await stepDelayed(h, 4000);

    const dsKey = datasetTrackerKey("12031", "parcels", pin);
    const ds = await trackerStatus(h, dsKey);
    assert.deepEqual(ds.counts.transforms.property, {
      ready: 0,
      running: 0,
      failed: 0,
      completed: 4,
      skipped: 0,
      rejected: 1,
      blocked: 0,
    });
    assert.deepEqual(ds.counts.transforms.sales, {
      ready: 0,
      running: 0,
      failed: 1,
      completed: 0,
      skipped: 2,
      rejected: 2,
      blocked: 0,
    });

    assert.equal(calls.get("sales:P-SKIP"), 1);
    assert.equal(calls.get("sales:P-REJECT"), 1);
    assert.equal(calls.get("sales:P-MISUSE"), 3);
    assert.equal(calls.get("sales:P-RETRY"), 4);
    assert.equal(calls.get("property:P-INVALID"), 1);

    const salesWork = await listWork(h, dsKey, "sales");
    const byIndex = new Map<number, InputArchiveStatus>();
    for (const item of salesWork.items) {
      byIndex.set(item.index, await archiveStatus(h, item.archiveId));
    }
    // P-SKIP completed property + skipped sales -> eligible and cleaned up.
    assert.equal(byIndex.get(0)!.cleanupEligible, true);
    assert.equal(byIndex.get(0)!.cleanup.phase, "deleted");
    assert.equal(
      byIndex.get(0)!.consumers[transformConsumerId("parcels", "sales")].reason,
      "NO_QUALIFYING_SALE",
    );
    // P-REJECT retained by sales with NO_HOUSE_NUMBER.
    assert.equal(byIndex.get(1)!.cleanupEligible, false);
    assert.equal(
      byIndex.get(1)!.consumers[transformConsumerId("parcels", "sales")].reason,
      "NO_HOUSE_NUMBER",
    );
    // P-RETRY still retrying with TEMPORARY_UNAVAILABLE and 0 unknownAttempts.
    assert.equal(byIndex.get(2)!.cleanupEligible, false);
    assert.equal(
      byIndex.get(2)!.consumers[transformConsumerId("parcels", "sales")].reason,
      "TEMPORARY_UNAVAILABLE",
    );
    assert.equal(
      byIndex.get(2)!.consumers[transformConsumerId("parcels", "sales")]
        .unknownAttempts ?? 0,
      0,
    );
    // P-MISUSE failed closed at CLI exit 2 -> 3 unknown attempts -> RETRY_EXHAUSTED.
    assert.equal(byIndex.get(3)!.cleanupEligible, false);
    assert.equal(
      byIndex.get(3)!.consumers[transformConsumerId("parcels", "sales")].reason,
      "RETRY_EXHAUSTED",
    );
    assert.equal(
      byIndex.get(3)!.consumers[transformConsumerId("parcels", "sales")]
        .unknownAttempts,
      3,
    );
    // P-INVALID rejected by real validate with VALIDATION_FAILED.
    assert.equal(byIndex.get(4)!.cleanupEligible, false);
    assert.equal(
      byIndex.get(4)!.consumers[transformConsumerId("parcels", "property")]
        .reason,
      "VALIDATION_FAILED",
    );

    assert.equal(await outputsCount(h, "12031", "County", pin), 4);
    assert.equal(await outputsCount(h, "12031", "Sales History", pin), 0);

    // Also verify real CLI block() pauses only the Tax branch while County sibling finishes.
    const blockRoot = await tmpRoot(t, "outcome-realcli-block-");
    await writeRealOutcomeManifestFixture(blockRoot, pin);
    const blockList = join(blockRoot, "duval.csv");
    await writeFile(blockList, "parcel_id\nP-1\nP-2\n");
    const blockEnv: NodeJS.ProcessEnv = {
      ...smokeEnv,
      HOME: blockRoot,
    };
    const blockPlanRes = await realCli(
      [
        "prepare",
        "--plan",
        "--offline",
        "--state",
        "FL",
        "--county",
        "Duval",
        "--data-group",
        "County",
        "--data-group",
        "Tax",
      ],
      60000,
      { ...blockEnv, ELEPHANT_CLI_CONFIGURATIONS_REF: pin },
    );
    assert.equal(blockPlanRes.ok, true);
    const bpr = blockPlanRes.report as typeof pr;
    const blockPlan: CountyPlan = {
      version: 1,
      configCommit: bpr.config_commit,
      state: "FL",
      county: "duval",
      scriptCounty: "duval",
      fips: "12031",
      dataGroups: ["County", "Tax"],
      sources: bpr.sources,
      datasets: bpr.datasets,
      transforms: bpr.transforms,
      publications: bpr.publications,
    };
    let taxCalls = 0;
    const blockCli: Cli = async (args, timeout, env) => {
      if (args[0] === "prepare" && args[1] === "fetch") {
        const row = JSON.parse(
          await readFile(cliFlag(args, "--input"), "utf8"),
        ) as { parcel_id: string };
        await writeFile(
          cliFlag(args, "--output-zip"),
          buildPreparedCaptureZip(row.parcel_id),
        );
        return { ok: true, report: { command: "prepare", operation: "fetch" } };
      }
      if (
        args[0] === "transform" &&
        cliFlag(args, "--transform") === "blocked_tax"
      )
        taxCalls++;
      return realCli(args, timeout, { ...blockEnv, ...env });
    };
    const { c: bc, h: bh } = await setupSharedNode(
      blockRoot,
      "duval",
      {
        retryMs: 1000,
        state: "FL",
        hosts: ["roll.example.org"],
        dataGroups: ["County", "Tax"],
        publish: { enabled: false, timeoutMs: 60000 },
        sources: { roll: { list: blockList, batchSize: 10, pacing } },
      },
      blockCli,
    );
    await advanceSource(bh, bc, blockPlan, "roll");
    await drainAll(bh);
    const bds = await trackerStatus(
      bh,
      datasetTrackerKey("12031", "parcels", pin),
    );
    assert.equal(bds.counts.transforms.property.completed, 2);
    assert.equal(bds.counts.transforms.blocked_tax.blocked, 1);
    assert.equal(bds.counts.transforms.blocked_tax.ready, 1);
    assert.equal(taxCalls, 1);
    const btw = await workerStatus(bh, "12031", "parcels", "blocked_tax", pin);
    assert.equal(btw?.blocked?.reason, "INCOMPATIBLE_HANDLER");
    assert.equal(btw?.nextRetryAt, undefined);
  },
);

test(
  "real Restate + real offline elephant-cli (outcomes binary): durable skip cleanup, reject retention, misuse exhaustion, and validated handoff",
  { skip: !restateBin || !outcomesCliBin || !smokeSchemaDir, timeout: 60000 },
  async (t) => {
    const root = await tmpRoot(t, "outcome-restate-realcli-");
    const restateDir = await tmpRoot(t, "outcome-restate-realcli-srv-");
    const pin = "e9".repeat(20);
    await writeRealOutcomeManifestFixture(root, pin);

    const listPath = join(root, "duval.csv");
    await writeFile(
      listPath,
      "parcel_id\nP-SKIP\nP-REJECT\nP-MISUSE\nP-INVALID\n",
    );

    const realCli = elephantCli(outcomesCliBin!);
    const smokeEnv: NodeJS.ProcessEnv = {
      HOME: root,
      ELEPHANT_CLI_CONFIGURATIONS: "",
      ELEPHANT_CLI_CONFIGURATIONS_REF: pin,
      ELEPHANT_SCHEMA_CACHE_DIR: smokeSchemaDir!,
      ELEPHANT_OFFLINE: "1",
    };

    const transformCounts: Record<string, number> = {};
    const hybridCli: Cli = async (args, timeout, env) => {
      if (args[0] === "prepare" && args[1] === "fetch") {
        const row = JSON.parse(
          await readFile(cliFlag(args, "--input"), "utf8"),
        ) as { parcel_id: string };
        await writeFile(
          cliFlag(args, "--output-zip"),
          buildPreparedCaptureZip(row.parcel_id),
        );
        return { ok: true, report: { command: "prepare", operation: "fetch" } };
      }
      if (args[0] === "transform") {
        const tid = cliFlag(args, "--transform");
        const zip = new AdmZip(cliFlag(args, "--input-zip"));
        const pid = (
          JSON.parse(zip.readAsText("captures/detail.json")) as {
            parcel_id: string;
          }
        ).parcel_id;
        const k = `${tid}:${pid}`;
        transformCounts[k] = (transformCounts[k] ?? 0) + 1;
      }
      return realCli(args, timeout, { ...smokeEnv, ...env });
    };

    const configPath = join(root, "config.yaml");
    await writeFile(
      configPath,
      JSON.stringify({
        nodeId: "testnode",
        storage: { provider: "filesystem", root },
        counties: {
          duval: {
            enabled: true,
            owner: "testnode",
            retryMs: 1000,
            state: "FL",
            hosts: ["roll.example.org"],
            dataGroups: ["County", "Sales History"],
            publish: { enabled: false, timeoutMs: 60000 },
            sources: { roll: { list: listPath, batchSize: 10, pacing } },
          },
        },
      }),
    );

    let app: Awaited<ReturnType<typeof start>> | undefined;
    t.after(async () => {
      await app?.close();
    });
    const { port, ingress, admin } = await startRestate(
      t,
      restateBin!,
      restateDir,
    );
    app = await start({
      config: configPath,
      admin,
      ingress,
      port: port + 3,
      interval: 150,
      serviceOptions: {
        root,
        resolve: async () => ({
          cli: hybridCli,
          version: "2.10.0-outcomes",
        }),
      },
    });

    const dsKey = datasetTrackerKey("12031", "parcels", pin);
    const getJson = async <T>(
      path: string,
      body?: unknown,
    ): Promise<T | null> => {
      const res = await fetch(ingress + path, {
        method: body === undefined ? "GET" : "POST",
        ...(body !== undefined
          ? {
              headers: { "content-type": "application/json" },
              body: JSON.stringify(body),
            }
          : {}),
        signal: AbortSignal.timeout(5000),
      });
      return res.ok ? ((await res.json()) as T) : null;
    };

    let converged = false;
    for (let i = 0; i < 150; i++) {
      const ds = await getJson<DatasetTrackerStatus>(
        `/DatasetTracker/${dsKey}/status`,
      );
      if (
        ds?.counts.transforms.property?.completed === 3 &&
        ds?.counts.transforms.property?.rejected === 1 &&
        ds?.counts.transforms.sales?.skipped === 2 &&
        ds?.counts.transforms.sales?.rejected === 2 &&
        ds?.counts.transforms.sales?.failed === 0
      ) {
        converged = true;
        break;
      }
      await wait(100);
    }
    assert.equal(converged, true);

    const salesWork = await getJson<TransformWorkPage>(
      `/DatasetTracker/${dsKey}/listTransformWork`,
      { transformId: "sales" },
    );
    assert.equal(salesWork?.items.length, 4);

    let skipDeleted = false;
    for (let i = 0; i < 50; i++) {
      const arc0 = await getJson<InputArchiveStatus>(
        `/InputArchive/${salesWork!.items[0].archiveId}/status`,
      );
      if (arc0?.cleanupEligible && arc0.cleanup.phase === "deleted") {
        skipDeleted = true;
        break;
      }
      await wait(50);
    }
    assert.equal(skipDeleted, true);

    // Reconcile must not re-run settled records.
    await fetch(`${ingress}/HarvestFleet/testnode/reconcile`, {
      method: "POST",
    });
    await wait(300);
    assert.equal(transformCounts["sales:P-SKIP"], 1);
    assert.equal(transformCounts["sales:P-REJECT"], 1);
    assert.equal(transformCounts["sales:P-MISUSE"], 3);
    assert.equal(transformCounts["property:P-INVALID"], 1);

    assert.equal(
      (
        await getJson<PublicationHandoffPage>(
          `/PublicationHandoff/${publicationHandoffKey("12031", "County")}/listOutputs`,
          { configCommit: pin },
        )
      )?.total,
      3,
    );
    assert.equal(
      (
        await getJson<PublicationHandoffPage>(
          `/PublicationHandoff/${publicationHandoffKey("12031", "Sales History")}/listOutputs`,
          { configCommit: pin },
        )
      )?.total,
      0,
    );
  },
);
