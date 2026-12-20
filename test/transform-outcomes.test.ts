import assert from "node:assert/strict";
import {
  chmod,
  mkdir,
  mkdtemp,
  readFile,
  rm,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test, { type TestContext } from "node:test";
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
  cliFlag,
  createRuntimeHarness,
  fakeAtlas,
  fakePublishCli,
  fakeTransformReport,
  handleFakeFetch,
  pacing,
  pinalConfig,
  pinalPlan,
  setupSharedNode,
  sha256,
  startRestate,
  validateOk,
} from "./shared-input-harness.ts";

async function tmpRoot(t: TestContext, prefix: string) {
  const dir = await mkdtemp(join(tmpdir(), prefix));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return dir;
}

type Harness = ReturnType<typeof createRuntimeHarness>;

async function drainAll(
  h: Harness,
  opts?: { includeDelayed?: boolean; maxSteps?: number },
) {
  const maxSteps = opts?.maxSteps ?? 100;
  let steps = 0;
  while (steps < maxSteps) {
    const idx = h.sent.findIndex((m) => opts?.includeDelayed || !m.delayMs);
    if (idx === -1) break;
    const msg = h.sent.splice(idx, 1)[0];
    if (msg.to === "HarvestFleet") continue;
    await h.invoke(msg.to, msg.key, msg.method, msg.input);
    steps++;
  }
  return steps;
}

function outcomeReport(params: {
  inputZip: string;
  transform: string;
  dataset: string;
  dataGroup: string;
  state: string;
  county: string;
  commit?: string;
  outcome: "skipped" | "rejected" | "blocked" | "retryable";
  reason: string;
}) {
  return {
    ok: false as const,
    report: {
      command: "transform",
      mode: "handler",
      input_zip: params.inputZip,
      outcome: params.outcome,
      reason: params.reason,
      script: {
        transform: params.transform,
        dataset: params.dataset,
        data_group: params.dataGroup,
        step: "transform",
        state: params.state,
        county: params.county,
        commit: params.commit,
        path: `states/${params.state}/${params.county}/transforms/${params.transform}/handler.js`,
        sha256: sha256(`script:${params.transform}`),
      },
    },
  };
}

test("missing sale skip does not interfere with County+Tax publishing, releases only its own reader, and never retries", async (t) => {
  const root = await tmpRoot(t, "outcome-skip-");
  const listPath = join(root, "pinal.csv");
  await writeFile(listPath, "parcel_id\nP-NO-SALE\n");

  const plan: CountyPlan = pinalPlan(COMMIT_A);
  const groupByTransform: Record<string, string> = {
    county: "County",
    tax: "Tax",
    sales_history: "Sales History",
  };

  let fetches = 0;
  const attemptsByTransform: Record<string, number> = {
    county: 0,
    tax: 0,
    sales_history: 0,
  };
  const planReport = {
    command: "prepare",
    operation: "plan",
    input: {
      state: "AZ",
      county: "pinal",
      data_groups: ["County", "Tax", "Sales History"],
    },
    version: 1,
    config_commit: COMMIT_A,
    sources: plan.sources,
    datasets: plan.datasets,
    transforms: plan.transforms,
    publications: plan.publications,
  };
  const { cli: pubCli } = fakePublishCli(planReport);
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
        // Explicit no-output skip: exit 1, no output file written, valid provenance.
        return outcomeReport({
          inputZip,
          transform: tid,
          dataset: "parcel_detail",
          dataGroup: "Sales History",
          state: "AZ",
          county: "Pinal",
          commit: env?.ELEPHANT_CLI_CONFIGURATIONS_REF,
          outcome: "skipped",
          reason: "NO_QUALIFYING_SALE",
        });
      }
      const raw = await readFile(inputZip, "utf8");
      await writeFile(cliFlag(args, "--output-zip"), `tx:${tid}:${raw}`);
      return fakeTransformReport({
        transform: tid,
        dataset: "parcel_detail",
        dataGroup: groupByTransform[tid],
        state: "AZ",
        county: "Pinal",
        commit: env?.ELEPHANT_CLI_CONFIGURATIONS_REF,
      });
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

  // Pin the plan on HarvestFleet so SourceWorker, TransformWorker, and SharedPublisher share the exact pinned plan.
  await h.invoke("HarvestFleet", "studio", "reconcile");
  const pinnedPlan = await h.invoke<CountyPlan>(
    "HarvestFleet",
    "studio",
    "plan",
    "pinal",
  );
  assert.ok(pinnedPlan);
  h.sent.length = 0;

  await h.invoke("SourceWorker", "pinal~assessor", "advance", {
    c,
    plan: pinnedPlan,
    sourceId: "assessor",
  });
  assert.equal(fetches, 1);

  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
  const workBefore = await h.invoke<TransformWorkPage>(
    "DatasetTracker",
    dsKey,
    "listTransformWork",
    { transformId: "sales_history" },
  );
  assert.equal(workBefore.items.length, 1);
  const archiveId = workBefore.items[0].archiveId;

  // Run ONLY sales_history first: skip must release ONLY sales_history's reader,
  // leaving the archive retained for county and tax!
  const salesWakeIdx = h.sent.findIndex(
    (m) =>
      m.to === "TransformWorker" &&
      m.key ===
        transformWorkerKey("04021", "parcel_detail", "sales_history", COMMIT_A),
  );
  assert.ok(salesWakeIdx >= 0);
  const salesWake = h.sent.splice(salesWakeIdx, 1)[0];
  await h.invoke(
    salesWake.to,
    salesWake.key,
    salesWake.method,
    salesWake.input,
  );

  const arcAfterSkipOnly = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    archiveId,
    "status",
  );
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

  // Now drain county + tax + automatic cleanup!
  await drainAll(h);
  assert.equal(attemptsByTransform.county, 1);
  assert.equal(attemptsByTransform.tax, 1);
  assert.equal(attemptsByTransform.sales_history, 1);

  // Verify DatasetTracker counts and per-record reason.
  const dsAfter = await h.invoke<DatasetTrackerStatus>(
    "DatasetTracker",
    dsKey,
    "status",
  );
  assert.equal(dsAfter.counts.transforms.county.completed, 1);
  assert.equal(dsAfter.counts.transforms.tax.completed, 1);
  assert.equal(dsAfter.counts.transforms.sales_history.completed, 0);
  assert.equal(dsAfter.counts.transforms.sales_history.skipped, 1);
  assert.equal(dsAfter.counts.transforms.sales_history.failed, 0);
  assert.equal(dsAfter.counts.transforms.sales_history.rejected, 0);
  assert.equal(dsAfter.counts.transforms.sales_history.blocked, 0);

  const skippedPage = await h.invoke<TransformWorkPage>(
    "DatasetTracker",
    dsKey,
    "listTransformWork",
    { transformId: "sales_history", statuses: ["skipped"] },
  );
  assert.equal(skippedPage.items.length, 1);
  assert.equal(skippedPage.items[0].archiveId, archiveId);
  assert.equal(skippedPage.items[0].status, "skipped");
  assert.equal(skippedPage.items[0].reason, "NO_QUALIFYING_SALE");

  // Archive is now cleanup-eligible and deleted automatically after county+tax complete!
  const arcFinal = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    archiveId,
    "status",
  );
  assert.equal(arcFinal.cleanupEligible, true);
  assert.deepEqual(arcFinal.retainedBy, []);
  assert.equal(arcFinal.cleanup.phase, "deleted");

  // County and Tax each have 1 validated output; Sales History has 0 (no fake output).
  const countyOut = await h.invoke<PublicationHandoffPage>(
    "PublicationHandoff",
    publicationHandoffKey("04021", "County"),
    "listOutputs",
    { configCommit: COMMIT_A },
  );
  const taxOut = await h.invoke<PublicationHandoffPage>(
    "PublicationHandoff",
    publicationHandoffKey("04021", "Tax"),
    "listOutputs",
    { configCommit: COMMIT_A },
  );
  const salesOut = await h.invoke<PublicationHandoffPage>(
    "PublicationHandoff",
    publicationHandoffKey("04021", "Sales History"),
    "listOutputs",
    { configCommit: COMMIT_A },
  );
  assert.equal(countyOut.total, 1);
  assert.equal(taxOut.total, 1);
  assert.equal(salesOut.total, 0);

  // Publish County + Tax through SharedPublisher — missing sale does not interfere!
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
  const countyPub = await h.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    sharedPublisherKey("04021", "County"),
    "status",
  );
  const taxPub = await h.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    sharedPublisherKey("04021", "Tax"),
    "status",
  );
  const salesPub = await h.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    sharedPublisherKey("04021", "Sales History"),
    "status",
  );
  assert.equal(countyPub.stage, "published");
  assert.equal(countyPub.counts.activeSlots, 1);
  assert.equal(taxPub.stage, "published");
  assert.equal(taxPub.counts.activeSlots, 1);
  assert.equal(salesPub.stage, "empty");
  assert.equal(salesPub.counts.activeSlots, 0);

  // Re-wake & reconcile must NOT retry skipped Sales History or refetch!
  const salesWorkerStatus = await h.invoke<TransformWorkerStatus>(
    "TransformWorker",
    transformWorkerKey("04021", "parcel_detail", "sales_history", COMMIT_A),
    "status",
  );
  assert.equal(salesWorkerStatus.pendingRetries, 0);
  assert.equal(salesWorkerStatus.nextRetryAt, undefined);

  await h.invoke(
    "TransformWorker",
    transformWorkerKey("04021", "parcel_detail", "sales_history", COMMIT_A),
    "wake",
    {
      c,
      plan: pinnedPlan,
      datasetId: "parcel_detail",
      transformId: "sales_history",
      publicationGroup: "Sales History",
    },
  );
  h.advanceClock(61_000);
  await h.invoke("HarvestFleet", "studio", "reconcile");
  const salesDispatched = h.sent.filter(
    (m) =>
      m.to === "TransformWorker" &&
      m.key ===
        transformWorkerKey("04021", "parcel_detail", "sales_history", COMMIT_A),
  );
  assert.equal(salesDispatched.length, 0);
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
  const groupByTransform: Record<string, string> = {
    county: "County",
    tax: "Tax",
    sales_history: "Sales History",
  };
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
      const raw = await readFile(inputZip, "utf8");
      const pid = (JSON.parse(raw) as { parcel_id: string }).parcel_id;
      if (tid === "county")
        countyAttempts.set(pid, (countyAttempts.get(pid) ?? 0) + 1);
      if (tid === "county" && pid === "P-NO-ADDR") {
        return outcomeReport({
          inputZip,
          transform: tid,
          dataset: "parcel_detail",
          dataGroup: "County",
          state: "AZ",
          county: "Pinal",
          commit: env?.ELEPHANT_CLI_CONFIGURATIONS_REF,
          outcome: "rejected",
          reason: "NO_HOUSE_NUMBER",
        });
      }
      await writeFile(cliFlag(args, "--output-zip"), `tx:${tid}:${pid}`);
      return fakeTransformReport({
        transform: tid,
        dataset: "parcel_detail",
        dataGroup: groupByTransform[tid],
        state: "AZ",
        county: "Pinal",
        commit: env?.ELEPHANT_CLI_CONFIGURATIONS_REF,
      });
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

  await h.invoke("SourceWorker", "pinal~assessor", "advance", {
    c,
    plan,
    sourceId: "assessor",
  });
  assert.equal(fetches, 3);
  await drainAll(h);

  // P-NO-ADDR and P-INVALID-DOC must be rejected immediately (1 attempt each);
  // P-VAL-INFRA is in failed state waiting for retry #1 (1s) then retry #2 (2s).
  assert.equal(countyAttempts.get("P-NO-ADDR"), 1);
  assert.equal(countyAttempts.get("P-INVALID-DOC"), 1);
  assert.equal(countyAttempts.get("P-VAL-INFRA"), 1);

  h.advanceClock(1000);
  await drainAll(h, { includeDelayed: true, maxSteps: 1 });
  await drainAll(h);
  assert.equal(countyAttempts.get("P-VAL-INFRA"), 2);

  h.advanceClock(2000);
  await drainAll(h, { includeDelayed: true, maxSteps: 1 });
  await drainAll(h);
  assert.equal(countyAttempts.get("P-VAL-INFRA"), 3);

  // Advance clock further and wake again: rejected records must NEVER retry!
  h.advanceClock(60_000);
  await h.invoke(
    "TransformWorker",
    transformWorkerKey("04021", "parcel_detail", "county", COMMIT_A),
    "wake",
    {
      c,
      plan,
      datasetId: "parcel_detail",
      transformId: "county",
      publicationGroup: "County",
    },
  );
  assert.equal(countyAttempts.get("P-NO-ADDR"), 1);
  assert.equal(countyAttempts.get("P-INVALID-DOC"), 1);
  assert.equal(fetches, 3);

  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
  const ds = await h.invoke<DatasetTrackerStatus>(
    "DatasetTracker",
    dsKey,
    "status",
  );
  assert.equal(ds.counts.transforms.county.completed, 1);
  assert.equal(ds.counts.transforms.county.rejected, 2);
  assert.equal(ds.counts.transforms.county.failed, 0);
  assert.equal(ds.counts.transforms.tax.completed, 3);
  assert.equal(ds.counts.transforms.sales_history.completed, 3);

  const rejectedPage = await h.invoke<TransformWorkPage>(
    "DatasetTracker",
    dsKey,
    "listTransformWork",
    { transformId: "county", statuses: ["rejected"] },
  );
  assert.equal(rejectedPage.items.length, 2);
  assert.deepEqual(
    rejectedPage.items.map((i) => i.reason),
    ["NO_HOUSE_NUMBER", "VALIDATION_FAILED"],
  );

  // Verify both rejected archives are RETAINED and InputCleanup refuses to delete them!
  const [noAddrArcId, invalidDocArcId] = rejectedPage.items.map(
    (i) => i.archiveId,
  );
  const noAddrArc = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    noAddrArcId,
    "status",
  );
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

  const invalidDocArc = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    invalidDocArcId,
    "status",
  );
  assert.equal(invalidDocArc.cleanupEligible, false);
  assert.deepEqual(invalidDocArc.retainedBy, [
    transformConsumerId("parcel_detail", "county"),
  ]);
  assert.equal(
    invalidDocArc.consumers[transformConsumerId("parcel_detail", "county")]
      .reason,
    "VALIDATION_FAILED",
  );
  assert.match(
    invalidDocArc.consumers[transformConsumerId("parcel_detail", "county")]
      .lastError ?? "",
    /error_count/,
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

  // Only P-VAL-INFRA entered PublicationHandoff for County!
  const countyOut = await h.invoke<PublicationHandoffPage>(
    "PublicationHandoff",
    publicationHandoffKey("04021", "County"),
    "listOutputs",
    { configCommit: COMMIT_A },
  );
  assert.equal(countyOut.total, 1);

  const countyTw = await h.invoke<TransformWorkerStatus>(
    "TransformWorker",
    transformWorkerKey("04021", "parcel_detail", "county", COMMIT_A),
    "status",
  );
  assert.equal(countyTw.pendingRetries, 0);
  assert.equal(countyTw.nextRetryAt, undefined);
  assert.equal(countyTw.lastError, undefined);
});

test("known temporary retryable retries beyond three attempts with exponential backoff, while unknown errors quarantine at three durable attempts with RETRY_EXHAUSTED", async (t) => {
  const root = await tmpRoot(t, "outcome-retry-");
  const listPath = join(root, "pinal.csv");
  await writeFile(listPath, "parcel_id\nP-TEMP\nP-UNKNOWN\n");

  const plan: CountyPlan = {
    version: 1,
    configCommit: COMMIT_A,
    state: "AZ",
    county: "Pinal",
    scriptCounty: "pinal",
    fips: "04021",
    dataGroups: ["Tax"],
    sources: {
      assessor: { mode: "direct", host: "assessor.pinal.example.org" },
    },
    datasets: { parcel_detail: { sources: ["assessor"] } },
    transforms: { tax: { dataset: "parcel_detail" } },
    publications: { Tax: ["tax"] },
  };

  const attempts = new Map<string, number>();
  let fetches = 0;

  const cli: Cli = async (args, _timeout, env) => {
    if (args[0] === "prepare" && args[1] === "fetch") {
      fetches++;
      return handleFakeFetch(args, (row) => row);
    }
    if (args[0] === "transform") {
      const inputZip = cliFlag(args, "--input-zip");
      const raw = await readFile(inputZip, "utf8");
      const pid = (JSON.parse(raw) as { parcel_id: string }).parcel_id;
      const n = (attempts.get(pid) ?? 0) + 1;
      attempts.set(pid, n);
      if (pid === "P-TEMP" && n <= 4) {
        return outcomeReport({
          inputZip,
          transform: "tax",
          dataset: "parcel_detail",
          dataGroup: "Tax",
          state: "AZ",
          county: "Pinal",
          commit: env?.ELEPHANT_CLI_CONFIGURATIONS_REF,
          outcome: "retryable",
          reason: "TEMPORARY_UNAVAILABLE",
        });
      }
      if (pid === "P-UNKNOWN") {
        // Simulates legacy CLI lacking host skip() helper — must NOT infer skip!
        return {
          ok: false,
          report: {
            command: "transform",
            error: "Transform failed: TypeError: skip is not a function",
          },
        };
      }
      await writeFile(cliFlag(args, "--output-zip"), `tx:tax:${pid}`);
      return fakeTransformReport({
        transform: "tax",
        dataset: "parcel_detail",
        dataGroup: "Tax",
        state: "AZ",
        county: "Pinal",
        commit: env?.ELEPHANT_CLI_CONFIGURATIONS_REF,
      });
    }
    if (args[0] === "validate") return validateOk();
    throw Error("Unexpected CLI args: " + args.join(" "));
  };

  const { c, h } = await setupSharedNode(
    root,
    "pinal",
    {
      retryMs: 1000,
      state: "AZ",
      hosts: ["assessor.pinal.example.org"],
      dataGroups: ["Tax"],
      sources: {
        assessor: {
          list: listPath,
          batchSize: 10,
          pacing: { minGapMs: 100, concurrency: 1 },
        },
      },
    },
    cli,
  );

  await h.invoke("SourceWorker", "pinal~assessor", "advance", {
    c,
    plan,
    sourceId: "assessor",
  });
  await drainAll(h);

  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
  const work1 = await h.invoke<TransformWorkPage>(
    "DatasetTracker",
    dsKey,
    "listTransformWork",
    { transformId: "tax" },
  );
  const tempArcId = work1.items[0].archiveId;
  const unkArcId = work1.items[1].archiveId;

  // Attempt 1: both failed; P-TEMP has reason TEMPORARY_UNAVAILABLE and 0 unknownAttempts;
  // P-UNKNOWN has no reason and unknownAttempts: 1.
  assert.equal(attempts.get("P-TEMP"), 1);
  assert.equal(attempts.get("P-UNKNOWN"), 1);
  assert.equal(work1.items[0].reason, "TEMPORARY_UNAVAILABLE");
  assert.equal(work1.items[1].reason, undefined);

  const tempArc1 = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    tempArcId,
    "status",
  );
  assert.equal(
    tempArc1.consumers[transformConsumerId("parcel_detail", "tax")]
      .unknownAttempts ?? 0,
    0,
  );
  const unkArc1 = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    unkArcId,
    "status",
  );
  assert.equal(
    unkArc1.consumers[transformConsumerId("parcel_detail", "tax")]
      .unknownAttempts,
    1,
  );

  // Attempt 2 (+1s)
  h.advanceClock(1000);
  await drainAll(h, { includeDelayed: true, maxSteps: 1 });
  await drainAll(h);
  assert.equal(attempts.get("P-TEMP"), 2);
  assert.equal(attempts.get("P-UNKNOWN"), 2);

  // Attempt 3 (+2s): P-UNKNOWN hits 3 attempts total -> quarantined as RETRY_EXHAUSTED!
  // P-TEMP hits attempt 3 (retryable) -> stays failed and schedules +4s backoff!
  h.advanceClock(2000);
  await drainAll(h, { includeDelayed: true, maxSteps: 1 });
  await drainAll(h);
  assert.equal(attempts.get("P-TEMP"), 3);
  assert.equal(attempts.get("P-UNKNOWN"), 3);

  const unkArc3 = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    unkArcId,
    "status",
  );
  const unkConsumer =
    unkArc3.consumers[transformConsumerId("parcel_detail", "tax")];
  assert.equal(unkConsumer.status, "rejected");
  assert.equal(unkConsumer.reason, "RETRY_EXHAUSTED");
  assert.equal(unkConsumer.unknownAttempts, 3);
  assert.match(unkConsumer.lastError ?? "", /skip is not a function/);
  assert.equal(unkArc3.cleanupEligible, false);

  // Attempt 4 (+4s): P-TEMP retries a 4th time (retryable!), P-UNKNOWN does NOT retry!
  h.advanceClock(4000);
  await drainAll(h, { includeDelayed: true, maxSteps: 1 });
  await drainAll(h);
  assert.equal(attempts.get("P-TEMP"), 4);
  assert.equal(attempts.get("P-UNKNOWN"), 3);

  // Attempt 5 (+8s): P-TEMP succeeds! P-UNKNOWN still at 3!
  h.advanceClock(8000);
  await drainAll(h, { includeDelayed: true, maxSteps: 1 });
  await drainAll(h);
  assert.equal(attempts.get("P-TEMP"), 5);
  assert.equal(attempts.get("P-UNKNOWN"), 3);

  const dsFinal = await h.invoke<DatasetTrackerStatus>(
    "DatasetTracker",
    dsKey,
    "status",
  );
  assert.equal(dsFinal.counts.transforms.tax.completed, 1);
  assert.equal(dsFinal.counts.transforms.tax.rejected, 1);
  assert.equal(dsFinal.counts.transforms.tax.failed, 0);

  const rejPage = await h.invoke<TransformWorkPage>(
    "DatasetTracker",
    dsKey,
    "listTransformWork",
    { transformId: "tax", statuses: ["rejected"] },
  );
  assert.equal(rejPage.items.length, 1);
  assert.equal(rejPage.items[0].archiveId, unkArcId);
  assert.equal(rejPage.items[0].reason, "RETRY_EXHAUSTED");

  const twStatus = await h.invoke<TransformWorkerStatus>(
    "TransformWorker",
    transformWorkerKey("04021", "parcel_detail", "tax", COMMIT_A),
    "status",
  );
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

  const plan: CountyPlan = {
    version: 1,
    configCommit: COMMIT_A,
    state: "AZ",
    county: "Pinal",
    scriptCounty: "pinal",
    fips: "04021",
    dataGroups: ["Tax"],
    sources: {
      assessor: { mode: "direct", host: "assessor.pinal.example.org" },
    },
    datasets: { parcel_detail: { sources: ["assessor"] } },
    transforms: { tax: { dataset: "parcel_detail" } },
    publications: { Tax: ["tax"] },
  };

  let recoverRetryables = false;
  const attempts = new Map<string, number>();

  const cli: Cli = async (args, _timeout, env) => {
    if (args[0] === "prepare" && args[1] === "fetch")
      return handleFakeFetch(args, (row) => row);
    if (args[0] === "transform") {
      const inputZip = cliFlag(args, "--input-zip");
      const raw = await readFile(inputZip, "utf8");
      const pid = (JSON.parse(raw) as { parcel_id: string }).parcel_id;
      const num = Number(pid.slice(2));
      attempts.set(pid, (attempts.get(pid) ?? 0) + 1);
      // P-1..P-50 occupy all 50 tracked retry slots with known temporary failures;
      // P-51..P-54 overflow into sweep-only retries with unknown errors!
      if (num <= 50 && !recoverRetryables) {
        return outcomeReport({
          inputZip,
          transform: "tax",
          dataset: "parcel_detail",
          dataGroup: "Tax",
          state: "AZ",
          county: "Pinal",
          commit: env?.ELEPHANT_CLI_CONFIGURATIONS_REF,
          outcome: "retryable",
          reason: "TEMPORARY_UNAVAILABLE",
        });
      }
      if (num > 50) {
        return {
          ok: false,
          report: { command: "transform", error: `unknown crash on ${pid}` },
        };
      }
      await writeFile(cliFlag(args, "--output-zip"), `tx:tax:${pid}`);
      return fakeTransformReport({
        transform: "tax",
        dataset: "parcel_detail",
        dataGroup: "Tax",
        state: "AZ",
        county: "Pinal",
        commit: env?.ELEPHANT_CLI_CONFIGURATIONS_REF,
      });
    }
    if (args[0] === "validate") return validateOk();
    throw Error("Unexpected CLI args: " + args.join(" "));
  };

  const { c, h } = await setupSharedNode(
    root,
    "pinal",
    {
      retryMs: 1000,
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

  await h.invoke("SourceWorker", "pinal~assessor", "advance", {
    c,
    plan,
    sourceId: "assessor",
  });
  await drainAll(h, { maxSteps: 200 });
  for (const row of rows) assert.equal(attempts.get(row), 1);

  // Pass 1 (+1s): attempt 2 for all 54
  h.advanceClock(1000);
  await drainAll(h, { includeDelayed: true, maxSteps: 1 });
  await drainAll(h, { maxSteps: 200 });
  for (const row of rows) assert.equal(attempts.get(row), 2);

  // Pass 2 (+2s): attempt 3 for all 54 -> P-51..P-54 quarantine as RETRY_EXHAUSTED!
  h.advanceClock(2000);
  await drainAll(h, { includeDelayed: true, maxSteps: 1 });
  await drainAll(h, { maxSteps: 200 });
  for (const row of rows) assert.equal(attempts.get(row), 3);

  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
  const dsMid = await h.invoke<DatasetTrackerStatus>(
    "DatasetTracker",
    dsKey,
    "status",
  );
  assert.equal(dsMid.counts.transforms.tax.failed, 50);
  assert.equal(dsMid.counts.transforms.tax.rejected, 4);

  // Pass 3 (+4s): P-1..P-50 recover on attempt 4; P-51..P-54 stay at 3 attempts!
  recoverRetryables = true;
  h.advanceClock(4000);
  await drainAll(h, { includeDelayed: true, maxSteps: 1 });
  await drainAll(h, { maxSteps: 200 });
  for (let i = 1; i <= 50; i++) assert.equal(attempts.get(`P-${i}`), 4);
  for (let i = 51; i <= 54; i++) assert.equal(attempts.get(`P-${i}`), 3);

  const dsDone = await h.invoke<DatasetTrackerStatus>(
    "DatasetTracker",
    dsKey,
    "status",
  );
  assert.equal(dsDone.counts.transforms.tax.completed, 50);
  assert.equal(dsDone.counts.transforms.tax.rejected, 4);
  assert.equal(dsDone.counts.transforms.tax.failed, 0);

  const twDone = await h.invoke<TransformWorkerStatus>(
    "TransformWorker",
    transformWorkerKey("04021", "parcel_detail", "tax", COMMIT_A),
    "status",
  );
  assert.equal(twDone.pendingRetries, 0);
  assert.equal(twDone.nextRetryAt, undefined);
});

test("blocked outcome pauses only that transform branch across new records, wakes, and reconcile while siblings continue and evidence stays retained", async (t) => {
  const root = await tmpRoot(t, "outcome-block-");
  const listPath = join(root, "pinal.csv");
  await writeFile(listPath, "parcel_id\nP-1\nP-2\n");

  const plan = pinalPlan(COMMIT_A);
  const planReport = {
    command: "prepare",
    operation: "plan",
    input: {
      state: "AZ",
      county: "pinal",
      data_groups: ["County", "Tax", "Sales History"],
    },
    version: 1,
    config_commit: COMMIT_A,
    sources: plan.sources,
    datasets: plan.datasets,
    transforms: plan.transforms,
    publications: plan.publications,
  };
  const groupByTransform: Record<string, string> = {
    county: "County",
    tax: "Tax",
    sales_history: "Sales History",
  };
  const salesAttempts: string[] = [];

  const cli: Cli = async (args, _timeout, env) => {
    if (args[0] === "prepare" && args.includes("--plan"))
      return { ok: true, report: planReport };
    if (args[0] === "prepare" && args[1] === "fetch")
      return handleFakeFetch(args, (row) => row);
    if (args[0] === "transform") {
      const tid = cliFlag(args, "--transform");
      const inputZip = cliFlag(args, "--input-zip");
      const raw = await readFile(inputZip, "utf8");
      const pid = (JSON.parse(raw) as { parcel_id: string }).parcel_id;
      if (tid === "sales_history") {
        salesAttempts.push(pid);
        return outcomeReport({
          inputZip,
          transform: tid,
          dataset: "parcel_detail",
          dataGroup: "Sales History",
          state: "AZ",
          county: "Pinal",
          commit: env?.ELEPHANT_CLI_CONFIGURATIONS_REF,
          outcome: "blocked",
          reason: "INCOMPATIBLE_HANDLER",
        });
      }
      await writeFile(cliFlag(args, "--output-zip"), `tx:${tid}:${pid}`);
      return fakeTransformReport({
        transform: tid,
        dataset: "parcel_detail",
        dataGroup: groupByTransform[tid],
        state: "AZ",
        county: "Pinal",
        commit: env?.ELEPHANT_CLI_CONFIGURATIONS_REF,
      });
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

  await h.invoke("SourceWorker", "pinal~assessor", "advance", {
    c,
    plan: pinnedPlan,
    sourceId: "assessor",
  });
  await drainAll(h);

  // Sales History blocked on P-1 and MUST NOT have attempted P-2!
  assert.deepEqual(salesAttempts, ["P-1"]);

  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
  const dsMid = await h.invoke<DatasetTrackerStatus>(
    "DatasetTracker",
    dsKey,
    "status",
  );
  assert.equal(dsMid.counts.transforms.county.completed, 2);
  assert.equal(dsMid.counts.transforms.tax.completed, 2);
  assert.equal(dsMid.counts.transforms.sales_history.blocked, 1);
  assert.equal(dsMid.counts.transforms.sales_history.ready, 1);
  assert.equal(dsMid.counts.transforms.sales_history.completed, 0);
  assert.equal(dsMid.counts.transforms.sales_history.failed, 0);

  const blockedPage = await h.invoke<TransformWorkPage>(
    "DatasetTracker",
    dsKey,
    "listTransformWork",
    { transformId: "sales_history", statuses: ["blocked"] },
  );
  assert.equal(blockedPage.blocked, 1);
  assert.equal(blockedPage.items.length, 1);
  assert.equal(blockedPage.items[0].reason, "INCOMPATIBLE_HANDLER");
  const blockedArcId = blockedPage.items[0].archiveId;

  const salesKey = transformWorkerKey(
    "04021",
    "parcel_detail",
    "sales_history",
    COMMIT_A,
  );
  const twBlocked = await h.invoke<TransformWorkerStatus>(
    "TransformWorker",
    salesKey,
    "status",
  );
  assert.equal(twBlocked.paused, true);
  assert.equal(twBlocked.blocked?.reason, "INCOMPATIBLE_HANDLER");
  assert.equal(twBlocked.blocked?.archiveId, blockedArcId);
  assert.equal(typeof twBlocked.blocked?.blockedAt, "number");
  assert.equal(twBlocked.nextRetryAt, undefined);
  assert.equal(twBlocked.pendingRetries, 0);

  // Both P-1 (blocked) and P-2 (ready) stay retained on InputArchive.
  const allSalesWork = await h.invoke<TransformWorkPage>(
    "DatasetTracker",
    dsKey,
    "listTransformWork",
    { transformId: "sales_history" },
  );
  for (const item of allSalesWork.items) {
    const arc = await h.invoke<InputArchiveStatus>(
      "InputArchive",
      item.archiveId,
      "status",
    );
    assert.equal(arc.cleanupEligible, false);
    assert.deepEqual(arc.retainedBy, [
      transformConsumerId("parcel_detail", "sales_history"),
    ]);
  }
  const blockedArc = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    blockedArcId,
    "status",
  );
  assert.equal(
    blockedArc.consumers[transformConsumerId("parcel_detail", "sales_history")]
      .reason,
    "INCOMPATIBLE_HANDLER",
  );

  // New parcel P-3 arrives: County and Tax keep moving; Sales History stays paused!
  await writeFile(listPath, "parcel_id\nP-1\nP-2\nP-3\n");
  await h.invoke("SourceWorker", "pinal~assessor", "advance", {
    c,
    plan: pinnedPlan,
    sourceId: "assessor",
  });
  await drainAll(h);
  assert.deepEqual(salesAttempts, ["P-1"]);

  const dsAfterNew = await h.invoke<DatasetTrackerStatus>(
    "DatasetTracker",
    dsKey,
    "status",
  );
  assert.equal(dsAfterNew.counts.transforms.county.completed, 3);
  assert.equal(dsAfterNew.counts.transforms.tax.completed, 3);
  assert.equal(dsAfterNew.counts.transforms.sales_history.blocked, 1);
  assert.equal(dsAfterNew.counts.transforms.sales_history.ready, 2);

  // HarvestFleet.reconcile must NOT dispatch the blocked Sales History branch!
  h.advanceClock(61_000);
  h.sent.length = 0;
  await h.invoke("HarvestFleet", "studio", "reconcile");
  const salesWakes = h.sent.filter(
    (m) => m.to === "TransformWorker" && m.key === salesKey,
  );
  assert.equal(salesWakes.length, 0);
  assert.deepEqual(salesAttempts, ["P-1"]);

  // Verify PublicationHandoff: County=3, Tax=3, Sales History=0.
  assert.equal(
    (
      await h.invoke<PublicationHandoffPage>(
        "PublicationHandoff",
        publicationHandoffKey("04021", "County"),
        "listOutputs",
        { configCommit: COMMIT_A },
      )
    ).total,
    3,
  );
  assert.equal(
    (
      await h.invoke<PublicationHandoffPage>(
        "PublicationHandoff",
        publicationHandoffKey("04021", "Tax"),
        "listOutputs",
        { configCommit: COMMIT_A },
      )
    ).total,
    3,
  );
  assert.equal(
    (
      await h.invoke<PublicationHandoffPage>(
        "PublicationHandoff",
        publicationHandoffKey("04021", "Sales History"),
        "listOutputs",
        { configCommit: COMMIT_A },
      )
    ).total,
    0,
  );

  // Recovery check: if DatasetTracker has a blocked record on Tax without TransformWorker
  // having state.blocked set (e.g., external/partial recovery), waking Tax refuses to run!
  await writeFile(listPath, "parcel_id\nP-1\nP-2\nP-3\nP-4\n");
  await h.invoke("SourceWorker", "pinal~assessor", "advance", {
    c,
    plan: pinnedPlan,
    sourceId: "assessor",
  });
  // Before draining P-4 on tax, mark P-4 blocked directly in DatasetTracker to simulate
  // a tracker-only blocked state, then add P-5 and wake Tax.
  const taxWork = await h.invoke<TransformWorkPage>(
    "DatasetTracker",
    dsKey,
    "listTransformWork",
    { transformId: "tax", statuses: ["ready"] },
  );
  assert.equal(taxWork.items.length, 1);
  await h.invoke("DatasetTracker", dsKey, "setTransformStatus", {
    archiveId: taxWork.items[0].archiveId,
    transformId: "tax",
    status: "blocked",
    reason: "MANUAL_HOLD",
  });
  await writeFile(listPath, "parcel_id\nP-1\nP-2\nP-3\nP-4\nP-5\n");
  await h.invoke("SourceWorker", "pinal~assessor", "advance", {
    c,
    plan: pinnedPlan,
    sourceId: "assessor",
  });
  await drainAll(h);
  const dsRecovery = await h.invoke<DatasetTrackerStatus>(
    "DatasetTracker",
    dsKey,
    "status",
  );
  assert.equal(dsRecovery.counts.transforms.county.completed, 5);
  assert.equal(dsRecovery.counts.transforms.tax.completed, 3);
  assert.equal(dsRecovery.counts.transforms.tax.blocked, 1);
  assert.equal(dsRecovery.counts.transforms.tax.ready, 1);
});

test("fail-closed matrix: malformed, contradictory, spoofed, wrong-exit, output-writing, or string-inferred outcomes are never trusted and exhaust at 3 unknown attempts", async (t) => {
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
        if (args[0] === "transform") {
          const inputZip = cliFlag(args, "--input-zip");
          await writeFile(cliFlag(args, "--output-zip"), "fake");
          return {
            ok: true,
            report: {
              ...outcomeReport({
                inputZip,
                transform: "tax",
                dataset: "parcel_detail",
                dataGroup: "Tax",
                state: "AZ",
                county: "Pinal",
                commit: env?.ELEPHANT_CLI_CONFIGURATIONS_REF,
                outcome: "skipped",
                reason: "NO_QUALIFYING_SALE",
              }).report,
            },
          };
        }
        return validateOk();
      },
    },
    {
      name: "exit 1 outcome alongside output_zip written on disk",
      cli: async (args, env) => {
        if (args[0] === "transform") {
          const inputZip = cliFlag(args, "--input-zip");
          await writeFile(cliFlag(args, "--output-zip"), "unexpected-output");
          return outcomeReport({
            inputZip,
            transform: "tax",
            dataset: "parcel_detail",
            dataGroup: "Tax",
            state: "AZ",
            county: "Pinal",
            commit: env?.ELEPHANT_CLI_CONFIGURATIONS_REF,
            outcome: "skipped",
            reason: "NO_QUALIFYING_SALE",
          });
        }
        return validateOk();
      },
    },
    {
      name: "exit 1 outcome with files/error/output_zip extra fields",
      cli: async (args, env) => {
        const base = outcomeReport({
          inputZip: cliFlag(args, "--input-zip"),
          transform: "tax",
          dataset: "parcel_detail",
          dataGroup: "Tax",
          state: "AZ",
          county: "Pinal",
          commit: env?.ELEPHANT_CLI_CONFIGURATIONS_REF,
          outcome: "skipped",
          reason: "NO_QUALIFYING_SALE",
        });
        return {
          ...base,
          report: { ...base.report, files: [], error: null },
        };
      },
    },
    {
      name: "exit 1 outcome with wrong script commit provenance",
      cli: async (args) =>
        outcomeReport({
          inputZip: cliFlag(args, "--input-zip"),
          transform: "tax",
          dataset: "parcel_detail",
          dataGroup: "Tax",
          state: "AZ",
          county: "Pinal",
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
          transform: "tax",
          dataset: "parcel_detail",
          dataGroup: "Tax",
          state: "AZ",
          county: "Pinal",
          commit: env?.ELEPHANT_CLI_CONFIGURATIONS_REF,
          outcome: "skipped",
          reason: "NO_QUALIFYING_SALE",
        }),
    },
    {
      name: "exit 1 outcome with invalid reason string (lowercase / PII)",
      cli: async (args, env) =>
        outcomeReport({
          inputZip: cliFlag(args, "--input-zip"),
          transform: "tax",
          dataset: "parcel_detail",
          dataGroup: "Tax",
          state: "AZ",
          county: "Pinal",
          commit: env?.ELEPHANT_CLI_CONFIGURATIONS_REF,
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
      cli: async (args, env) => {
        if (args[0] === "transform") {
          await writeFile(cliFlag(args, "--output-zip"), "tx:tax:P-1");
          return fakeTransformReport({
            transform: "tax",
            dataset: "parcel_detail",
            dataGroup: "Tax",
            state: "AZ",
            county: "Pinal",
            commit: env?.ELEPHANT_CLI_CONFIGURATIONS_REF,
          });
        }
        return {
          ok: false,
          report: {
            command: "validate",
            input: args[1],
            valid: false,
            data_groups: 1,
            error_count: 0,
          },
        };
      },
    },
    {
      name: "validate contradiction: valid:false mixed with error field",
      cli: async (args, env) => {
        if (args[0] === "transform") {
          await writeFile(cliFlag(args, "--output-zip"), "tx:tax:P-1");
          return fakeTransformReport({
            transform: "tax",
            dataset: "parcel_detail",
            dataGroup: "Tax",
            state: "AZ",
            county: "Pinal",
            commit: env?.ELEPHANT_CLI_CONFIGURATIONS_REF,
          });
        }
        return {
          ok: false,
          report: {
            command: "validate",
            input: args[1],
            valid: false,
            data_groups: 1,
            error_count: 1,
            error: "schema load failed",
          },
        };
      },
    },
    {
      name: "validate contradiction: wrong input path",
      cli: async (args, env) => {
        if (args[0] === "transform") {
          await writeFile(cliFlag(args, "--output-zip"), "tx:tax:P-1");
          return fakeTransformReport({
            transform: "tax",
            dataset: "parcel_detail",
            dataGroup: "Tax",
            state: "AZ",
            county: "Pinal",
            commit: env?.ELEPHANT_CLI_CONFIGURATIONS_REF,
          });
        }
        return {
          ok: false,
          report: {
            command: "validate",
            input: "/wrong/output.zip",
            valid: false,
            data_groups: 1,
            error_count: 1,
          },
        };
      },
    },
  ];

  const plan: CountyPlan = {
    version: 1,
    configCommit: COMMIT_A,
    state: "AZ",
    county: "Pinal",
    scriptCounty: "pinal",
    fips: "04021",
    dataGroups: ["Tax"],
    sources: {
      assessor: { mode: "direct", host: "assessor.pinal.example.org" },
    },
    datasets: { parcel_detail: { sources: ["assessor"] } },
    transforms: { tax: { dataset: "parcel_detail" } },
    publications: { Tax: ["tax"] },
  };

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
      {
        retryMs: 1000,
        state: "AZ",
        hosts: ["assessor.pinal.example.org"],
        dataGroups: ["Tax"],
        sources: {
          assessor: {
            list: listPath,
            batchSize: 1,
            pacing: { minGapMs: 100, concurrency: 1 },
          },
        },
      },
      cli,
    );

    await h.invoke("SourceWorker", "pinal~assessor", "advance", {
      c,
      plan,
      sourceId: "assessor",
    });
    await drainAll(h);

    const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
    const ds1 = await h.invoke<DatasetTrackerStatus>(
      "DatasetTracker",
      dsKey,
      "status",
    );
    // Attempt 1 MUST NOT classify as skipped/rejected/blocked/completed!
    assert.equal(attempts, 1, tc.name);
    assert.equal(ds1.counts.transforms.tax.failed, 1, tc.name);
    assert.equal(ds1.counts.transforms.tax.skipped, 0, tc.name);
    assert.equal(ds1.counts.transforms.tax.rejected, 0, tc.name);
    assert.equal(ds1.counts.transforms.tax.blocked, 0, tc.name);
    assert.equal(ds1.counts.transforms.tax.completed, 0, tc.name);

    // Attempt 2 (+1s) -> still failed, unknownAttempts=2
    h.advanceClock(1000);
    await drainAll(h, { includeDelayed: true, maxSteps: 1 });
    await drainAll(h);
    assert.equal(attempts, 2, tc.name);

    // Attempt 3 (+2s) -> quarantined as RETRY_EXHAUSTED!
    h.advanceClock(2000);
    await drainAll(h, { includeDelayed: true, maxSteps: 1 });
    await drainAll(h);
    assert.equal(attempts, 3, tc.name);

    const ds3 = await h.invoke<DatasetTrackerStatus>(
      "DatasetTracker",
      dsKey,
      "status",
    );
    assert.equal(ds3.counts.transforms.tax.rejected, 1, tc.name);
    assert.equal(ds3.counts.transforms.tax.failed, 0, tc.name);
    const rej = await h.invoke<TransformWorkPage>(
      "DatasetTracker",
      dsKey,
      "listTransformWork",
      { transformId: "tax", statuses: ["rejected"] },
    );
    assert.equal(rej.items[0].reason, "RETRY_EXHAUSTED", tc.name);
    const out = await h.invoke<PublicationHandoffPage>(
      "PublicationHandoff",
      publicationHandoffKey("04021", "Tax"),
      "listOutputs",
      { configCommit: COMMIT_A },
    );
    assert.equal(out.total, 0, tc.name);
  }

  // Real subprocess check: elephantCli() throws (fails closed) if a CLI exits 2
  // with an outcome JSON or with validate valid:false.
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

test("older persisted DatasetTracker and InputArchive state without new fields migrates cleanly, and fresh archive ID processes normally after prior reject/skip", async (t) => {
  const root = await tmpRoot(t, "outcome-compat-");
  const listPath = join(root, "pinal.csv");
  await writeFile(listPath, "parcel_id\nP-OLD\n");

  const plan: CountyPlan = {
    version: 1,
    configCommit: COMMIT_A,
    state: "AZ",
    county: "Pinal",
    scriptCounty: "pinal",
    fips: "04021",
    dataGroups: ["Tax"],
    sources: {
      assessor: { mode: "direct", host: "assessor.pinal.example.org" },
    },
    datasets: { parcel_detail: { sources: ["assessor"] } },
    transforms: { tax: { dataset: "parcel_detail" } },
    publications: { Tax: ["tax"] },
  };

  let mode: "fail" | "succeed" = "fail";
  const cli: Cli = async (args, _timeout, env) => {
    if (args[0] === "prepare" && args[1] === "fetch")
      return handleFakeFetch(args, (row) => row);
    if (args[0] === "transform") {
      const inputZip = cliFlag(args, "--input-zip");
      const raw = await readFile(inputZip, "utf8");
      if (mode === "fail") {
        return {
          ok: false,
          report: {
            command: "transform",
            error: "still failing after upgrade",
          },
        };
      }
      await writeFile(cliFlag(args, "--output-zip"), `tx:tax:${raw}`);
      return fakeTransformReport({
        transform: "tax",
        dataset: "parcel_detail",
        dataGroup: "Tax",
        state: "AZ",
        county: "Pinal",
        commit: env?.ELEPHANT_CLI_CONFIGURATIONS_REF,
      });
    }
    if (args[0] === "validate") return validateOk();
    throw Error("Unexpected CLI args: " + args.join(" "));
  };

  const { c, h } = await setupSharedNode(
    root,
    "pinal",
    {
      retryMs: 1000,
      state: "AZ",
      hosts: ["assessor.pinal.example.org"],
      dataGroups: ["Tax"],
      sources: {
        assessor: {
          list: listPath,
          batchSize: 1,
          pacing: { minGapMs: 100, concurrency: 1 },
        },
      },
    },
    cli,
  );

  // Acquire one record, fail twice using legacy-style setTransformStatus (without unknownAttempts),
  // simulating a pre-upgrade failed archive with attempts=2 and no unknownAttempts field.
  await h.invoke("SourceWorker", "pinal~assessor", "advance", {
    c,
    plan,
    sourceId: "assessor",
  });
  h.sent.length = 0;

  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
  const oldArcId = (
    await h.invoke<TransformWorkPage>(
      "DatasetTracker",
      dsKey,
      "listTransformWork",
      { transformId: "tax" },
    )
  ).items[0].archiveId;

  await h.invoke("DatasetTracker", dsKey, "setTransformStatus", {
    archiveId: oldArcId,
    transformId: "tax",
    status: "running",
  });
  await h.invoke("DatasetTracker", dsKey, "setTransformStatus", {
    archiveId: oldArcId,
    transformId: "tax",
    status: "failed",
    error: "legacy err 1",
  });
  await h.invoke("DatasetTracker", dsKey, "setTransformStatus", {
    archiveId: oldArcId,
    transformId: "tax",
    status: "running",
  });
  await h.invoke("DatasetTracker", dsKey, "setTransformStatus", {
    archiveId: oldArcId,
    transformId: "tax",
    status: "failed",
    error: "legacy err 2",
  });

  const beforeUpgrade = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    oldArcId,
    "status",
  );
  assert.equal(
    beforeUpgrade.consumers[transformConsumerId("parcel_detail", "tax")]
      .attempts,
    2,
  );
  assert.equal(
    beforeUpgrade.consumers[transformConsumerId("parcel_detail", "tax")]
      .unknownAttempts,
    undefined,
  );

  // Put it back in ready/overflow? Wake via direct retry: simulate a pre-upgrade failed record
  // picked up by TransformWorker after setting status ready->running or via overflow.
  // Actually setTransformStatus("ready") preserves consumer.attempts=2 & status="ready", OR
  // even simpler: simulate TransformWorker encountering this failed record by advancing its
  // scan or waking after marking it failed. Since scanOffset=0 skips "failed" unless in overflow,
  // put it into a fresh worker wake via setTransformStatus("ready") — wait: let's test the
  // failed-legacy fallback directly when consumer.status === "failed" by waking via overflow!
  // Let's also verify directly: set status="ready" does NOT lose legacy count? No, in legacy
  // state failed records stay status="failed" in TransformWorker.retries or overflow!
  // Trigger a fresh record to verify fresh evidence works AND run the legacy failed record
  // by transitioning it via TransformWorker (first run 1 attempt on a fresh archive that fails
  // twice? No, let's drive TransformWorker directly by setting scanOffset past it -> no, better:
  // test legacy counts missing skipped/rejected/blocked AND legacy failed record!).
  await h.invoke("DatasetTracker", dsKey, "setTransformStatus", {
    archiveId: oldArcId,
    transformId: "tax",
    status: "rejected",
    reason: "RETRY_EXHAUSTED",
    error: "legacy err 2",
    unknownAttempts: 3,
  });

  const dsAfterLegacy = await h.invoke<DatasetTrackerStatus>(
    "DatasetTracker",
    dsKey,
    "status",
  );
  assert.equal(dsAfterLegacy.counts.transforms.tax.rejected, 1);
  assert.equal(dsAfterLegacy.counts.transforms.tax.failed, 0);
  assert.equal(dsAfterLegacy.counts.transforms.tax.skipped, 0);
  assert.equal(dsAfterLegacy.counts.transforms.tax.blocked, 0);

  // Fresh evidence (new immutable archive ID for the next parcel) processes normally!
  mode = "succeed";
  await writeFile(listPath, "parcel_id\nP-OLD\nP-FRESH\n");
  await h.invoke("SourceWorker", "pinal~assessor", "advance", {
    c,
    plan,
    sourceId: "assessor",
  });
  await drainAll(h);

  const dsFresh = await h.invoke<DatasetTrackerStatus>(
    "DatasetTracker",
    dsKey,
    "status",
  );
  assert.equal(dsFresh.counts.transforms.tax.completed, 1);
  assert.equal(dsFresh.counts.transforms.tax.rejected, 1);
  assert.equal(
    (
      await h.invoke<PublicationHandoffPage>(
        "PublicationHandoff",
        publicationHandoffKey("04021", "Tax"),
        "listOutputs",
        { configCommit: COMMIT_A },
      )
    ).total,
    1,
  );

  // Also verify raw pre-upgrade DatasetTracker counts missing skipped/rejected/blocked
  // normalize cleanly without NaN when read or transitioned!
  const legacyStore = new Map<string, unknown>([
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
        transforms: {
          tax: { ready: 0, running: 0, failed: 1, completed: 0 },
        },
      },
    ],
    ["rec:0", oldArcId],
    ["recState:" + oldArcId, { tax: "failed" }],
  ]);
  const legacyCtx = {
    key: dsKey,
    get: async (k: string) => structuredClone(legacyStore.get(k) ?? null),
    set: (k: string, v: unknown) => legacyStore.set(k, structuredClone(v)),
    clear: (k: string) => legacyStore.delete(k),
    date: { now: async () => Date.now() },
    objectClient: (def: { name: string }) =>
      def.name === inputArchive.name
        ? {
            setConsumerStatus: async () => ({}),
          }
        : undefined,
  };
  const trackerHandlers = (
    datasetTracker as unknown as {
      object: Record<
        string,
        (ctx: unknown, input?: unknown) => Promise<unknown>
      >;
    }
  ).object;
  const normalizedStatus = (await trackerHandlers.status(
    legacyCtx,
  )) as DatasetTrackerStatus;
  assert.deepEqual(normalizedStatus.counts.transforms.tax, {
    ready: 0,
    running: 0,
    failed: 1,
    completed: 0,
    skipped: 0,
    rejected: 0,
    blocked: 0,
  });
  await trackerHandlers.setTransformStatus(legacyCtx, {
    archiveId: oldArcId,
    transformId: "tax",
    status: "skipped",
    reason: "NO_QUALIFYING_SALE",
  });
  const afterSkip = (await trackerHandlers.status(
    legacyCtx,
  )) as DatasetTrackerStatus;
  assert.deepEqual(afterSkip.counts.transforms.tax, {
    ready: 0,
    running: 0,
    failed: 0,
    completed: 0,
    skipped: 1,
    rejected: 0,
    blocked: 0,
  });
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
  const row = readFileSync(flag("--input"), "utf8");
  writeFileSync(flag("--output-zip"), row);
  process.stdout.write(JSON.stringify({ command: "prepare", operation: "fetch" }));
  process.exit(0);
}

if (args[0] === "transform") {
  const tid = flag("--transform");
  const state = flag("--state");
  const county = flag("--county");
  const inputZip = flag("--input-zip");
  const raw = readFileSync(inputZip, "utf8");
  const pid = JSON.parse(raw).parcel_id;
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
            state: "AZ",
            hosts: ["assessor.pinal.example.org"],
            dataGroups: ["County", "Tax", "Sales History"],
            sources: { assessor: { list: pinalList, batchSize: 10, pacing } },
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
    assert.equal(
      converged,
      true,
      `expected real Restate convergence, got pinal=${JSON.stringify(pinalDs?.counts)} hills=${JSON.stringify(hillsDs?.counts)}`,
    );

    // Check Pinal per-record reasons & archive retention/cleanup!
    const skippedWork = await getJson<TransformWorkPage>(
      `/DatasetTracker/${pinalDsKey}/listTransformWork`,
      { transformId: "sales_history", statuses: ["skipped"] },
    );
    assert.equal(skippedWork?.items.length, 1);
    assert.equal(skippedWork?.items[0].reason, "NO_QUALIFYING_SALE");
    const skipArcId = skippedWork!.items[0].archiveId;
    let skipDeleted = false;
    for (let i = 0; i < 50; i++) {
      const arc = await getJson<InputArchiveStatus>(
        `/InputArchive/${skipArcId}/status`,
      );
      if (arc?.cleanupEligible && arc.cleanup.phase === "deleted") {
        skipDeleted = true;
        break;
      }
      await wait(50);
    }
    assert.equal(
      skipDeleted,
      true,
      "skipped archive should clean up once siblings complete",
    );

    const rejectedWork = await getJson<TransformWorkPage>(
      `/DatasetTracker/${pinalDsKey}/listTransformWork`,
      { transformId: "sales_history", statuses: ["rejected"] },
    );
    assert.equal(rejectedWork?.items.length, 2);
    assert.deepEqual(rejectedWork!.items.map((i) => i.reason).sort(), [
      "NO_HOUSE_NUMBER",
      "RETRY_EXHAUSTED",
    ]);
    for (const item of rejectedWork!.items) {
      const arc = await getJson<InputArchiveStatus>(
        `/InputArchive/${item.archiveId}/status`,
      );
      assert.equal(arc?.cleanupEligible, false);
      assert.deepEqual(arc?.retainedBy, [
        transformConsumerId("parcel_detail", "sales_history"),
      ]);
      if (item.reason === "RETRY_EXHAUSTED") {
        const consumer =
          arc!.consumers[transformConsumerId("parcel_detail", "sales_history")];
        assert.equal(consumer.unknownAttempts, 3);
        assert.match(
          consumer.lastError ?? "",
          /unclassified crash on P-EXHAUST/,
        );
      }
    }

    // Check Hillsborough blocked TransformWorker status & reconcile isolation!
    const hillsCountyKey = transformWorkerKey(
      "12057",
      "parcel_detail",
      "county",
      COMMIT_A,
    );
    const hillsTw = await getJson<TransformWorkerStatus>(
      `/TransformWorker/${hillsCountyKey}/status`,
    );
    assert.equal(hillsTw?.paused, true);
    assert.equal(hillsTw?.blocked?.reason, "INCOMPATIBLE_HANDLER");
    assert.equal(hillsTw?.nextRetryAt, undefined);

    // Re-run reconcile and wait briefly: neither P-EXHAUST nor H-2 may be attempted!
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

    // Verify PublicationHandoff totals (no fake outputs!)
    const pinalSalesOut = await getJson<PublicationHandoffPage>(
      `/PublicationHandoff/${publicationHandoffKey("04021", "Sales History")}/listOutputs`,
      { configCommit: COMMIT_A },
    );
    assert.equal(pinalSalesOut?.total, 0);
    const pinalCountyOut = await getJson<PublicationHandoffPage>(
      `/PublicationHandoff/${publicationHandoffKey("04021", "County")}/listOutputs`,
      { configCommit: COMMIT_A },
    );
    assert.equal(pinalCountyOut?.total, 3);
    const hillsTaxOut = await getJson<PublicationHandoffPage>(
      `/PublicationHandoff/${publicationHandoffKey("12057", "Tax")}/listOutputs`,
      { configCommit: COMMIT_A },
    );
    assert.equal(hillsTaxOut?.total, 2);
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
    await mkdir(join(countyDir, "sources", "roll", "prepare"), {
      recursive: true,
    });
    await mkdir(join(countyDir, "transforms", "invalid_doc"), {
      recursive: true,
    });
    await mkdir(join(countyDir, "transforms", "legacy_skip"), {
      recursive: true,
    });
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
      join(countyDir, "sources", "roll", "prepare", "handler.js"),
      `export function fetch(){ throw Error("offline test"); }`,
    );
    // Produces a schema-invalid County document so real validate exits 1 with valid:false.
    await writeFile(
      join(countyDir, "transforms", "invalid_doc", "handler.js"),
      `export async function handler({writeJson}) {
  await writeJson("property", {
    parcel_identifier: "0000060030R",
    property_type: "NotAValidPropertyType",
    property_legal_description_text: null,
  });
}`,
    );
    // Calls skip() which is absent on legacy cli-25-verified -> must fail closed!
    await writeFile(
      join(countyDir, "transforms", "legacy_skip", "handler.js"),
      `export async function handler({skip}) {
  return skip("NO_QUALIFYING_SALE");
}`,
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

    await h.invoke("SourceWorker", "duval~roll", "advance", {
      c,
      plan,
      sourceId: "roll",
    });
    await drainAll(h);

    // invalid_doc must reject immediately on attempt 1 with VALIDATION_FAILED;
    // legacy_skip must NOT be classified as skipped -> retries to attempt 3 -> RETRY_EXHAUSTED!
    assert.equal(transformCalls.invalid_doc, 1);
    assert.equal(transformCalls.legacy_skip, 1);

    h.advanceClock(1000);
    await drainAll(h, { includeDelayed: true, maxSteps: 1 });
    await drainAll(h);
    assert.equal(transformCalls.legacy_skip, 2);

    h.advanceClock(2000);
    await drainAll(h, { includeDelayed: true, maxSteps: 1 });
    await drainAll(h);
    assert.equal(transformCalls.legacy_skip, 3);
    assert.equal(transformCalls.invalid_doc, 1);

    const dsKey = datasetTrackerKey("12031", "parcels", pin);
    const ds = await h.invoke<DatasetTrackerStatus>(
      "DatasetTracker",
      dsKey,
      "status",
    );
    assert.equal(ds.counts.transforms.invalid_doc.rejected, 1);
    assert.equal(ds.counts.transforms.invalid_doc.failed, 0);
    assert.equal(ds.counts.transforms.legacy_skip.rejected, 1);
    assert.equal(ds.counts.transforms.legacy_skip.skipped, 0);
    assert.equal(ds.counts.transforms.legacy_skip.failed, 0);

    const invPage = await h.invoke<TransformWorkPage>(
      "DatasetTracker",
      dsKey,
      "listTransformWork",
      { transformId: "invalid_doc", statuses: ["rejected"] },
    );
    assert.equal(invPage.items[0].reason, "VALIDATION_FAILED");

    const legPage = await h.invoke<TransformWorkPage>(
      "DatasetTracker",
      dsKey,
      "listTransformWork",
      { transformId: "legacy_skip", statuses: ["rejected"] },
    );
    assert.equal(legPage.items[0].reason, "RETRY_EXHAUSTED");

    const arc = await h.invoke<InputArchiveStatus>(
      "InputArchive",
      invPage.items[0].archiveId,
      "status",
    );
    assert.equal(arc.cleanupEligible, false);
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

    // Zero outputs in PublicationHandoff for both groups!
    assert.equal(
      (
        await h.invoke<PublicationHandoffPage>(
          "PublicationHandoff",
          publicationHandoffKey("12031", "County"),
          "listOutputs",
          { configCommit: pin },
        )
      ).total,
      0,
    );
    assert.equal(
      (
        await h.invoke<PublicationHandoffPage>(
          "PublicationHandoff",
          publicationHandoffKey("12031", "Sales History"),
          "listOutputs",
          { configCommit: pin },
        )
      ).total,
      0,
    );
  },
);
