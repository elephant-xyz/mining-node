import assert from "node:assert/strict";
import { chmod, mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import test from "node:test";
import { setTimeout as wait } from "node:timers/promises";
import AdmZip from "adm-zip";
import type { CountyPlan } from "../src/county-plan.ts";
import {
  transformWorkerKey,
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
    assert.equal(
      (await archiveStatus(h, rejArcId)).consumers[
        transformConsumerId("parcel_detail", "tax")
      ].reason,
      "RETRY_EXHAUSTED",
      tc.name,
    );
    assert.equal(await outputsCount(h, "04021", "Tax", COMMIT_A), 0, tc.name);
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

const restateBin = process.env.RESTATE_SERVER;
const smokeCliBin = process.env.ELEPHANT_CLI_BIN;
const smokeSchemaDir = process.env.ELEPHANT_SCHEMA_CACHE_DIR;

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
  const script = {
    transform: tid,
    dataset: "parcel_detail",
    data_group: group,
    step: "transform",
    state,
    county,
    commit: process.env.ELEPHANT_CLI_CONFIGURATIONS_REF,
    path: "states/" + state + "/" + county + "/transforms/" + tid + "/handler.js",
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
  { skip: !smokeCliBin || !smokeSchemaDir, timeout: 60000 },
  async (t) => {
    const root = await tmpRoot(t, "outcome-realcli-");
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
    const realCli = elephantCli(smokeCliBin!);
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
