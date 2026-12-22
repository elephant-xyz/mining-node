import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer as createHttpServer } from "node:http";
import { chmod, mkdir, mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { setTimeout as wait } from "node:timers/promises";
import AdmZip from "adm-zip";
import { createArtifactStore } from "../src/artifact-store.ts";
import { readConfig } from "../src/config.ts";
import type { CountyPlan } from "../src/county-plan.ts";
import {
  transformWorkerKey,
  type TransformWorkerStatus,
} from "../src/dataset-dispatch.ts";
import {
  datasetTracker,
  datasetTrackerKey,
  inputArchive,
  transformArtifactKey,
  transformConsumerId,
  transformOutputKey,
  type CanonicalCounty,
  type DatasetTrackerStatus,
  type InputArchiveStatus,
  type StorageArchiveRef,
} from "../src/input-state.ts";
import { start } from "../src/main.ts";
import { elephantCli, type Cli } from "../src/mortgage-publish.ts";
import {
  publicationHandoff,
  publicationHandoffKey,
  publicationSlotKey,
  type PublicationHandoffPage,
  type PublicationHandoffStatus,
  type ValidatedOutputRecord,
} from "../src/publication-handoff.ts";
import { services } from "../src/services.ts";
import {
  advanceSource as advance,
  archiveStatus,
  cliFlag,
  COMMIT_A,
  COMMIT_B,
  createRuntimeHarness,
  drainSent,
  fakeTransformOutcomeReport,
  fakeTransformReport,
  handleFakeFetch,
  openGate,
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
  wakeTransform as wake,
  writeOwner,
  type RuntimeHarness as Harness,
  type ServiceDef,
} from "./shared-input-harness.ts";

const SHA_1 = "1".repeat(64);
const SHA_2 = "2".repeat(64);
const SHA_3 = "3".repeat(64);
const SCRIPT_SHA_1 = "4".repeat(64);
const SCRIPT_SHA_2 = "5".repeat(64);

const sacCounty: CanonicalCounty = {
  state: "CA",
  county: "Sacramento",
  scriptCounty: "sacramento",
  fips: "06067",
};

const outputsPage = (
  h: Harness,
  fips: string,
  group: string,
  configCommit: string,
  offset = 0,
  limit = 100,
) =>
  h.invoke<PublicationHandoffPage>(
    "PublicationHandoff",
    publicationHandoffKey(fips, group),
    "listOutputs",
    { configCommit, offset, limit },
  );

async function taxTransform(
  args: string[],
  raw: string,
  env?: NodeJS.ProcessEnv,
) {
  await writeFile(cliFlag(args, "--output-zip"), `tx:${raw}`);
  return fakeTransformReport({
    transform: "tax",
    dataset: "parcel_detail",
    dataGroup: "Tax",
    state: "AZ",
    county: "Pinal",
    commit: env?.ELEPHANT_CLI_CONFIGURATIONS_REF,
  });
}

function makeOutputArchive(params: {
  fips: string;
  configCommit: string;
  datasetId: string;
  transformId: string;
  publicationGroup: string;
  inputArchiveId: string;
  sha256: string;
  bytes: number;
}): StorageArchiveRef {
  return {
    kind: "storage",
    location: transformArtifactKey(params),
    sha256: params.sha256,
    bytes: params.bytes,
  };
}

const drainDispatch = (
  h: Harness,
  { maxSteps = 200, includeDelayed = false } = {},
) =>
  drainSent(
    h,
    (m) =>
      (m.to === "TransformWorker" || m.to === "DatasetAssembler") &&
      (includeDelayed || !m.delayMs),
    maxSteps,
  );

const delayOf = (h: Harness, to: string) =>
  h.sent.find((m) => m.to === to && m.delayMs)?.delayMs;

async function fireDelayed(h: Harness, to: string) {
  const idx = h.sent.findIndex((m) => m.to === to && m.delayMs);
  assert.ok(idx >= 0, `expected delayed ${to} message`);
  const [msg] = h.sent.splice(idx, 1);
  await h.invoke(msg.to, msg.key, msg.method, msg.input);
}

async function stepDelayed(h: Harness, to: string, advanceMs: number) {
  h.advanceClock(advanceMs);
  await fireDelayed(h, to);
  await drainDispatch(h, { maxSteps: 200 });
}

test("PublicationHandoff persists durable, idempotent, producer-distinct and pin-isolated outputs for 3.6", async () => {
  const h = createRuntimeHarness([
    inputArchive,
    datasetTracker,
    publicationHandoff,
  ] as unknown as ServiceDef[]);
  const key = publicationHandoffKey("06067", "Property Improvement");
  assert.equal(key, "06067~property_improvement");
  const record = (input: unknown) =>
    h.invoke<{ created: boolean; record: ValidatedOutputRecord }>(
      "PublicationHandoff",
      key,
      "recordOutput",
      input,
    );

  const in1 = "s-" + "a".repeat(64);
  const in2 = "s-" + "b".repeat(64);
  const in1RevB = "s-" + "c".repeat(64);

  const out1 = {
    county: sacCounty,
    publicationGroup: "Property Improvement",
    configCommit: COMMIT_A,
    owner: "node-a",
    generation: 1,
    archive: makeOutputArchive({
      fips: "06067",
      configCommit: COMMIT_A,
      datasetId: "permits_s1",
      transformId: "permits_s1",
      publicationGroup: "Property Improvement",
      inputArchiveId: in1,
      sha256: SHA_1,
      bytes: 1200,
    }),
    producer: {
      datasetId: "permits_s1",
      transformId: "permits_s1",
      scriptPath: "states/CA/Sacramento/transforms/permits_s1/handler.js",
      scriptSha256: SCRIPT_SHA_1,
    },
    lineage: {
      inputArchiveId: in1,
      inputKind: "source" as const,
      sourceId: "permits_services1",
      runId: "2026-12-01-backfill-initial",
      recordKey: "1001",
      recordIndex: 1,
      inputSha256: "9".repeat(64),
    },
    cliVersion: "2.11.0",
  };

  const first = await record(out1);
  assert.equal(first.created, true);
  assert.equal(
    first.record.workId,
    transformOutputKey({
      fips: "06067",
      configCommit: COMMIT_A,
      datasetId: "permits_s1",
      transformId: "permits_s1",
      publicationGroup: "Property Improvement",
      inputArchiveId: in1,
    }),
  );
  assert.equal(
    first.record.slotId,
    publicationSlotKey({
      fips: "06067",
      publicationGroup: "Property Improvement",
      datasetId: "permits_s1",
      transformId: "permits_s1",
      recordKey: "1001",
    }),
  );
  assert.notEqual(first.record.workId, first.record.slotId);

  const replay = await record(out1);
  assert.equal(replay.created, false);
  assert.deepEqual(replay.record, first.record);

  await assert.rejects(
    () => record({ ...out1, archive: { ...out1.archive, sha256: SHA_2 } }),
    /Conflicting/,
  );

  const second = await record({
    ...out1,
    archive: makeOutputArchive({
      fips: "06067",
      configCommit: COMMIT_A,
      datasetId: "permits_s5",
      transformId: "permits_s5",
      publicationGroup: "Property Improvement",
      inputArchiveId: in2,
      sha256: SHA_2,
      bytes: 1400,
    }),
    producer: {
      datasetId: "permits_s5",
      transformId: "permits_s5",
      scriptPath: "states/CA/Sacramento/transforms/permits_s5/handler.js",
      scriptSha256: SCRIPT_SHA_2,
    },
    lineage: {
      ...out1.lineage,
      inputArchiveId: in2,
      sourceId: "permits_services5",
      inputSha256: "8".repeat(64),
    },
  });
  assert.equal(second.created, true);
  assert.notEqual(second.record.slotId, first.record.slotId);
  assert.notEqual(second.record.workId, first.record.workId);

  const replacement = await record({
    ...out1,
    configCommit: COMMIT_B,
    generation: 2,
    archive: makeOutputArchive({
      fips: "06067",
      configCommit: COMMIT_B,
      datasetId: "permits_s1",
      transformId: "permits_s1",
      publicationGroup: "Property Improvement",
      inputArchiveId: in1RevB,
      sha256: SHA_3,
      bytes: 1500,
    }),
    lineage: { ...out1.lineage, inputArchiveId: in1RevB },
  });
  assert.equal(replacement.created, true);
  assert.equal(replacement.record.slotId, first.record.slotId);
  assert.notEqual(replacement.record.workId, first.record.workId);

  const pageA = await outputsPage(h, "06067", "Property Improvement", COMMIT_A);
  assert.equal(pageA.total, 2);
  assert.deepEqual(
    pageA.items.map((x) => x.producer.transformId),
    ["permits_s1", "permits_s5"],
  );
  assert.ok(pageA.items.every((x) => x.configCommit === COMMIT_A));

  const pageB = await outputsPage(h, "06067", "Property Improvement", COMMIT_B);
  assert.equal(pageB.total, 1);
  assert.equal(pageB.items[0].workId, replacement.record.workId);

  const slots = await h.invoke<PublicationHandoffPage>(
    "PublicationHandoff",
    key,
    "listSlots",
    { offset: 0, limit: 1 },
  );
  assert.equal(slots.total, 2);
  assert.equal(slots.items.length, 1);
  assert.equal(slots.items[0].workId, replacement.record.workId);
  assert.equal(slots.nextOffset, 1);

  const status = await h.invoke<PublicationHandoffStatus | null>(
    "PublicationHandoff",
    key,
    "status",
  );
  assert.equal(status?.slotCount, 2);
  assert.equal(status?.totalWorks, 3);

  await assert.rejects(
    () => record({ ...out1, configCommit: COMMIT_B }),
    /location mismatch/,
  );
});

test("pass-through dispatches all selected transform branches immediately while the second fetch is blocked", async (t) => {
  const root = await tmpRoot(t, "dispatch-pt-");
  const listPath = join(root, "pinal.csv");
  await writeFile(listPath, "parcel_id\n00101-A\n00102-B\n");

  const secondStarted = Promise.withResolvers<void>();
  const releaseSecond = Promise.withResolvers<void>();
  const plan = pinalPlan(COMMIT_A);
  const groupByTransform: Record<string, string> = {
    county: "County",
    tax: "Tax",
    sales_history: "Sales History",
  };
  let fetchCount = 0;
  let assembleCalls = 0;
  const cliCalls: { args: string[]; ref?: string }[] = [];

  const fakeCli: Cli = async (args, _timeout, env) => {
    cliCalls.push({ args, ref: env?.ELEPHANT_CLI_CONFIGURATIONS_REF });
    if (args[0] === "prepare" && args[1] === "assemble") {
      assembleCalls++;
      throw Error("pass-through must never invoke prepare assemble");
    }
    if (args[0] === "prepare" && args[1] === "fetch") {
      fetchCount++;
      return handleFakeFetch(args, async (row) => {
        if (row.includes("00102-B")) {
          secondStarted.resolve();
          await releaseSecond.promise;
        }
        return `prepared:${row}`;
      });
    }
    if (args[0] === "transform") {
      assert.ok(!args.includes("--data-group"));
      assert.ok(!args.includes("--source"));
      assert.ok(args.includes("--embed-captures"));
      const tid = cliFlag(args, "--transform");
      await writeFile(
        cliFlag(args, "--output-zip"),
        `transformed:${tid}:${await readFile(cliFlag(args, "--input-zip"), "utf8")}`,
      );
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
    fakeCli,
  );
  const advancePromise = advance(h, c, plan, "assessor");

  await secondStarted.promise;
  assert.equal(fetchCount, 2);
  assert.equal(h.sent.filter((m) => m.to === "TransformWorker").length, 3);

  await drainDispatch(h);
  assert.equal(assembleCalls, 0);

  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
  const dsMid = await trackerStatus(h, dsKey);
  assert.equal(dsMid.counts.readyRecords, 1);
  for (const tid of ["county", "tax", "sales_history"])
    assert.equal(dsMid.counts.transforms[tid].completed, 1);

  const store = createArtifactStore({ provider: "filesystem", root });
  for (const [tid, group] of Object.entries(groupByTransform)) {
    const page = await outputsPage(h, "04021", group, COMMIT_A);
    assert.equal(page.total, 1);
    const rec = page.items[0];
    assert.equal(rec.configCommit, COMMIT_A);
    assert.equal(rec.producer.transformId, tid);
    assert.equal(rec.lineage.sourceId, "assessor");
    const mat = await store.materialize(
      rec.archive,
      join(root, `verify-${tid}-1.zip`),
    );
    assert.equal(
      await readFile(mat.path, "utf8"),
      `transformed:${tid}:prepared:{"parcel_id":"00101-A"}`,
    );
  }

  const workPage = await h.invoke<{ items: { archiveId: string }[] }>(
    "DatasetTracker",
    dsKey,
    "listTransformWork",
    { transformId: "county" },
  );
  assert.equal(
    (await archiveStatus(h, workPage.items[0].archiveId)).cleanupEligible,
    true,
  );

  releaseSecond.resolve();
  await advancePromise;
  await drainDispatch(h);
  assert.equal(fetchCount, 2);
  assert.equal(assembleCalls, 0);
  for (const group of Object.values(groupByTransform))
    assert.equal(await outputsCount(h, "04021", group, COMMIT_A), 2);
  assert.ok(cliCalls.every((call) => call.ref === COMMIT_A));
});

test("failure of only Tax transform and validation retains input, does not block siblings, and retries with exponential backoff without refetch", async (t) => {
  const root = await tmpRoot(t, "dispatch-tax-retry-");
  const listPath = join(root, "pinal.csv");
  await writeFile(listPath, "parcel_id\n00101-A\n");

  const plan = pinalPlan(COMMIT_A);
  const groupByTransform: Record<string, string> = {
    county: "County",
    tax: "Tax",
    sales_history: "Sales History",
  };
  let fetchCount = 0;
  let taxAttempts = 0;

  const fakeCli: Cli = async (args, _timeout, env) => {
    if (args[0] === "prepare" && args[1] === "fetch") {
      fetchCount++;
      return handleFakeFetch(args, (row) => `prepared:${row}`);
    }
    if (args[0] === "transform") {
      const tid = cliFlag(args, "--transform");
      if (tid === "tax" && ++taxAttempts === 1) {
        return {
          ok: false,
          report: { command: "transform", error: "transient tax parse" },
        };
      }
      await writeFile(
        cliFlag(args, "--output-zip"),
        `tx:${tid}:${await readFile(cliFlag(args, "--input-zip"), "utf8")}`,
      );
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
      const content = await readFile(args[1], "utf8");
      if (content.startsWith("tx:tax:") && taxAttempts === 2) {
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

  let failHandoffOnce = true;
  const { c, h } = await setupSharedNode(
    root,
    "pinal",
    { retryMs: 2000, ...pinalConfig(listPath, 1) },
    fakeCli,
    {
      beforeInvoke: (service, key, method) => {
        if (
          service === "PublicationHandoff" &&
          key === publicationHandoffKey("04021", "Tax") &&
          method === "recordOutput" &&
          failHandoffOnce
        ) {
          failHandoffOnce = false;
          throw Error("simulated crash before durable handoff");
        }
      },
    },
  );

  await advance(h, c, plan, "assessor");
  assert.equal(fetchCount, 1);

  await drainDispatch(h);
  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
  const archiveId = (
    await h.invoke<{ items: { archiveId: string }[] }>(
      "DatasetTracker",
      dsKey,
      "listTransformWork",
      { transformId: "tax" },
    )
  ).items[0].archiveId;

  const arcAfter1 = await archiveStatus(h, archiveId);
  assert.equal(arcAfter1.cleanupEligible, false);
  assert.deepEqual(arcAfter1.retainedBy, [
    transformConsumerId("parcel_detail", "tax"),
  ]);
  assert.equal(await outputsCount(h, "04021", "County", COMMIT_A), 1);
  assert.equal(await outputsCount(h, "04021", "Sales History", COMMIT_A), 1);
  assert.equal(await outputsCount(h, "04021", "Tax", COMMIT_A), 0);

  const taxBranchKey = transformWorkerKey(
    "04021",
    "parcel_detail",
    "tax",
    COMMIT_A,
  );
  assert.equal(
    h.sent.find(
      (m) => m.to === "TransformWorker" && m.key === taxBranchKey && m.delayMs,
    )?.delayMs,
    2000,
  );

  h.advanceClock(2000);
  await drainDispatch(h, { includeDelayed: true, maxSteps: 1 });
  await drainDispatch(h);
  assert.equal(taxAttempts, 2);
  await assert.rejects(() =>
    readFile(
      join(
        root,
        transformArtifactKey({
          fips: "04021",
          configCommit: COMMIT_A,
          datasetId: "parcel_detail",
          transformId: "tax",
          publicationGroup: "Tax",
          inputArchiveId: archiveId,
        }),
      ),
    ),
  );
  assert.equal((await archiveStatus(h, archiveId)).cleanupEligible, false);
  assert.equal(
    h.sent.find(
      (m) => m.to === "TransformWorker" && m.key === taxBranchKey && m.delayMs,
    )?.delayMs,
    4000,
  );

  h.advanceClock(4000);
  await assert.rejects(
    () => drainDispatch(h, { includeDelayed: true, maxSteps: 1 }),
    /simulated crash before durable handoff/,
  );
  const arcAfterCrash = await archiveStatus(h, archiveId);
  assert.equal(arcAfterCrash.cleanupEligible, false);
  assert.equal(
    arcAfterCrash.consumers[transformConsumerId("parcel_detail", "tax")].status,
    "running",
  );

  await wake(h, c, plan, "parcel_detail", "tax", "Tax");
  assert.equal(fetchCount, 1);
  const arcFinal = await archiveStatus(h, archiveId);
  assert.equal(arcFinal.cleanupEligible, true);
  assert.deepEqual(arcFinal.retainedBy, []);
  assert.equal(await outputsCount(h, "04021", "Tax", COMMIT_A), 1);
  const taxStatus = await h.invoke<TransformWorkerStatus>(
    "TransformWorker",
    taxBranchKey,
    "status",
  );
  assert.equal(taxStatus.pendingRetries, 0);
});

test("due retry keeps the forward wake chain alive and converges a diverged completed consumer without hot-looping", async (t) => {
  const root = await tmpRoot(t, "dispatch-retry-chain-");
  const listPath = join(root, "pinal.csv");
  await writeFile(listPath, "parcel_id\nP-1\nP-2\nP-3\nP-4\n");

  let failP1Once = true;

  const fakeCli: Cli = async (args, _timeout, env) => {
    if (args[0] === "prepare" && args[1] === "fetch")
      return handleFakeFetch(args, (row) => row);
    if (args[0] === "transform") {
      const raw = await readFile(cliFlag(args, "--input-zip"), "utf8");
      if (raw.includes("P-1") && failP1Once) {
        failP1Once = false;
        return { ok: false, report: { command: "transform", error: "fail1" } };
      }
      return taxTransform(args, raw, env);
    }
    if (args[0] === "validate") return validateOk();
    throw Error("Unexpected CLI args: " + args.join(" "));
  };

  const { c, h } = await setupSharedNode(
    root,
    "pinal",
    taxOnlyCounty(listPath, 10),
    fakeCli,
  );
  await advance(h, c, taxOnlyPlan, "assessor");

  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
  const work = await h.invoke<{ items: { archiveId: string }[] }>(
    "DatasetTracker",
    dsKey,
    "listTransformWork",
    { transformId: "tax", offset: 0, limit: 10 },
  );
  // Pre-complete P-2 only on InputArchive to simulate tracker/archive divergence.
  await h.invoke("InputArchive", work.items[1].archiveId, "setConsumerStatus", {
    consumerId: transformConsumerId("parcel_detail", "tax"),
    status: "completed",
  });

  const oneWake = h.sent.find((m) => m.to === "TransformWorker")!;
  h.sent.length = 0;
  await h.invoke(oneWake.to, oneWake.key, oneWake.method, oneWake.input);

  h.advanceClock(1000);
  const steps = await drainDispatch(h, { maxSteps: 20 });
  assert.ok(
    steps < 20,
    `expected bounded drain without hot loop, got ${steps}`,
  );

  const ds = await trackerStatus(h, dsKey);
  assert.equal(ds.counts.transforms.tax.completed, 4);
  assert.equal(ds.counts.transforms.tax.ready, 0);
});

test("transform retry overflow (> 50 failures) does not hot-loop, advances past failing items, and recovers even an ownership-aborted overflow candidate", async (t) => {
  const root = await tmpRoot(t, "dispatch-overflow-");
  const total = 53;
  const rows = Array.from({ length: total }, (_, i) => `P-${i + 1}`);
  const listPath = join(root, "pinal.csv");
  await writeFile(listPath, ["parcel_id", ...rows].join("\n") + "\n");

  let failAllExceptLast = true;
  let flipOwnerOnP51Once = true;
  let ownerFilePath = "";
  const attemptsByRow = new Map<string, number>();

  const fakeCli: Cli = async (args, _timeout, env) => {
    if (args[0] === "prepare" && args[1] === "fetch")
      return handleFakeFetch(args, (row) => row);
    if (args[0] === "transform") {
      const raw = await readFile(cliFlag(args, "--input-zip"), "utf8");
      const pid = (JSON.parse(raw) as { parcel_id: string }).parcel_id;
      attemptsByRow.set(pid, (attemptsByRow.get(pid) ?? 0) + 1);
      if (failAllExceptLast && pid !== `P-${total}`)
        return { ok: false, report: { command: "transform", error: "fail" } };
      // Simulate an ownership change mid-transform on overflow candidate P-51:
      // guardedRun aborts after DatasetTracker marked P-51 "running", and the
      // overflow sweep must still pick it up once ownership is restored!
      if (!failAllExceptLast && pid === "P-51" && flipOwnerOnP51Once) {
        flipOwnerOnP51Once = false;
        await writeOwner(ownerFilePath, "other-node", 2);
      }
      return taxTransform(args, raw, env);
    }
    if (args[0] === "validate") return validateOk();
    throw Error("Unexpected CLI args: " + args.join(" "));
  };

  const { c, h, ownerFile } = await setupSharedNode(
    root,
    "pinal",
    taxOnlyCounty(listPath, 100),
    fakeCli,
  );
  ownerFilePath = ownerFile;
  await advance(h, c, taxOnlyPlan, "assessor");

  const steps = await drainDispatch(h, { maxSteps: 200 });
  assert.ok(
    steps < 120,
    `expected bounded drain without hot loop, got ${steps}`,
  );
  for (const row of rows) assert.equal(attemptsByRow.get(row), 1);

  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
  const dsMid = await trackerStatus(h, dsKey);
  assert.equal(dsMid.counts.transforms.tax.completed, 1);
  assert.equal(dsMid.counts.transforms.tax.failed, 52);

  // Fix failures -> tracked 50 complete, then overflow sweep hits P-51 which aborts on owner flip!
  failAllExceptLast = false;
  h.advanceClock(2000);
  await drainDispatch(h, { includeDelayed: true, maxSteps: 200 });
  const dsAborted = await trackerStatus(h, dsKey);
  assert.equal(dsAborted.counts.transforms.tax.running, 1);

  // Restore owner and wake branch -> overflow sweep picks up orphaned "running" P-51 + P-52!
  await writeOwner(ownerFile);
  await wake(h, c, taxOnlyPlan, "parcel_detail", "tax", "Tax");
  await drainDispatch(h, { maxSteps: 50 });
  const dsDone = await trackerStatus(h, dsKey);
  assert.equal(dsDone.counts.transforms.tax.completed, total);
  assert.equal(dsDone.counts.transforms.tax.failed, 0);
  assert.equal(dsDone.counts.transforms.tax.running, 0);
});

test("permanent tracked transform failures never starve overflow retries, respect backoff, and never block new ready records", async (t) => {
  const root = await tmpRoot(t, "dispatch-overflow-fair-");
  const initialTotal = 55;
  const rows = Array.from({ length: initialTotal }, (_, i) => `P-${i + 1}`);
  const listPath = join(root, "pinal.csv");
  await writeFile(listPath, ["parcel_id", ...rows].join("\n") + "\n");

  // P-1..P-50 and P-51 fail permanently; P-52..P-54 recover after initial failure; P-55 succeeds immediately.
  let failTransient = true;
  let fetches = 0;
  const attemptsByRow = new Map<string, number>();

  const fakeCli: Cli = async (args, _timeout, env) => {
    if (args[0] === "prepare" && args[1] === "fetch") {
      fetches++;
      return handleFakeFetch(args, (row) => row);
    }
    if (args[0] === "transform") {
      const raw = await readFile(cliFlag(args, "--input-zip"), "utf8");
      const pid = (JSON.parse(raw) as { parcel_id: string }).parcel_id;
      const num = Number(pid.slice(2));
      attemptsByRow.set(pid, (attemptsByRow.get(pid) ?? 0) + 1);
      if (num <= 51 || (failTransient && num <= 54))
        return fakeTransformOutcomeReport({
          inputZip: cliFlag(args, "--input-zip"),
          transform: "tax",
          dataset: "parcel_detail",
          dataGroup: "Tax",
          state: "AZ",
          county: "Pinal",
          commit: env?.ELEPHANT_CLI_CONFIGURATIONS_REF,
          outcome: "retryable",
          reason: "TEMPORARY_UNAVAILABLE",
        });
      return taxTransform(args, raw, env);
    }
    if (args[0] === "validate") return validateOk();
    throw Error("Unexpected CLI args: " + args.join(" "));
  };

  const { c, h } = await setupSharedNode(
    root,
    "pinal",
    taxOnlyCounty(listPath, 100),
    fakeCli,
  );
  await advance(h, c, taxOnlyPlan, "assessor");
  assert.equal(fetches, initialTotal);

  const initialSteps = await drainDispatch(h, { maxSteps: 200 });
  assert.ok(initialSteps < 120, `expected bounded drain, got ${initialSteps}`);
  for (const row of rows) assert.equal(attemptsByRow.get(row), 1);

  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
  const twKey = transformWorkerKey("04021", "parcel_detail", "tax", COMMIT_A);
  const twInitial = await h.invoke<TransformWorkerStatus>(
    "TransformWorker",
    twKey,
    "status",
  );
  assert.equal(twInitial.pendingRetries, 50);
  assert.ok(twInitial.nextRetryAt !== undefined);
  assert.equal(delayOf(h, "TransformWorker"), 1000);

  // Invoking the scheduled wake early (before clock advances) must not retry early or hot-loop.
  await wake(h, c, taxOnlyPlan, "parcel_detail", "tax", "Tax");
  assert.equal(attemptsByRow.get("P-51"), 1);
  assert.equal(attemptsByRow.get("P-52"), 1);

  // Advance 1s (first backoff): P-1..P-51 still fail permanently, P-52..P-54 recover automatically
  // via the scheduled delayed wake (no manual wake needed, no refetch).
  failTransient = false;
  h.advanceClock(1000);
  // Also deliver a brand-new ready record P-56 while retries are due: it must not be blocked.
  await writeFile(listPath, ["parcel_id", ...rows, "P-56"].join("\n") + "\n");
  await advance(h, c, taxOnlyPlan, "assessor");
  assert.equal(fetches, initialTotal + 1);

  // Deliver the now-due delayed wake, then drain only immediate wakes so future delayed wakes stay queued.
  await fireDelayed(h, "TransformWorker");
  const recoverySteps = await drainDispatch(h, { maxSteps: 200 });
  assert.ok(
    recoverySteps < 150,
    `expected bounded recovery, got ${recoverySteps}`,
  );
  assert.equal(await outputsCount(h, "04021", "Tax", COMMIT_A), 5); // P-55, P-56, P-52, P-53, P-54
  assert.equal(attemptsByRow.get("P-52"), 2);
  assert.equal(attemptsByRow.get("P-53"), 2);
  assert.equal(attemptsByRow.get("P-54"), 2);
  assert.equal(attemptsByRow.get("P-56"), 1);
  // Permanent overflow failure P-51 was attempted once in pass 1 and must now wait 2s backoff.
  assert.equal(attemptsByRow.get("P-51"), 2);
  const twAfterPass1 = await h.invoke<TransformWorkerStatus>(
    "TransformWorker",
    twKey,
    "status",
  );
  assert.equal(twAfterPass1.pendingRetries, 50);
  assert.equal(delayOf(h, "TransformWorker"), 2000);

  // Advance only 1s (< 2s backoff): P-51 must NOT retry early.
  h.advanceClock(1000);
  await wake(h, c, taxOnlyPlan, "parcel_detail", "tax", "Tax");
  assert.equal(attemptsByRow.get("P-51"), 2);

  // Advance another 1s (total 2s): fire the scheduled delayed wake (no manual wake!) ->
  // P-51 retries fairly alongside P-1..P-50 and schedules the next 4s backoff wake.
  await stepDelayed(h, "TransformWorker", 1000);
  assert.equal(attemptsByRow.get("P-1"), 3);
  assert.equal(attemptsByRow.get("P-50"), 3);
  assert.equal(attemptsByRow.get("P-51"), 3);
  assert.equal(delayOf(h, "TransformWorker"), 4000);
  assert.equal(fetches, initialTotal + 1);
  assert.equal(
    (await trackerStatus(h, dsKey)).counts.transforms.tax.completed,
    5,
  );
});

test("two independent producer feeds with identical local record IDs deliver distinct handoffs to one canonical county/group", async (t) => {
  const root = await tmpRoot(t, "dispatch-sac-");
  const list1 = join(root, "s1.csv");
  const list5 = join(root, "s5.csv");
  await writeFile(list1, "OBJECTID\n1001\n");
  await writeFile(list5, "OBJECTID\n1001\n");

  const plan: CountyPlan = {
    version: 1,
    configCommit: COMMIT_A,
    state: "CA",
    county: "sacramento",
    scriptCounty: "sacramento",
    fips: "06067",
    dataGroups: ["Property Improvement"],
    sources: {
      permits_services1: { mode: "direct", host: "services1.arcgis.com" },
      permits_services5: { mode: "direct", host: "services5.arcgis.com" },
    },
    datasets: {
      permits_s1: { sources: ["permits_services1"] },
      permits_s5: { sources: ["permits_services5"] },
    },
    transforms: {
      permits_s1: { dataset: "permits_s1" },
      permits_s5: { dataset: "permits_s5" },
    },
    publications: { "Property Improvement": ["permits_s1", "permits_s5"] },
  };

  const fakeCli: Cli = async (args, _timeout, env) => {
    if (args[0] === "prepare" && args[1] === "fetch")
      return handleFakeFetch(args, (row, src) => `feed:${src}:${row}`);
    if (args[0] === "transform") {
      const tid = cliFlag(args, "--transform");
      await writeFile(
        cliFlag(args, "--output-zip"),
        `out:${tid}:${await readFile(cliFlag(args, "--input-zip"), "utf8")}`,
      );
      return fakeTransformReport({
        transform: tid,
        dataset: tid,
        dataGroup: "Property Improvement",
        state: "CA",
        county: "Sacramento",
        commit: env?.ELEPHANT_CLI_CONFIGURATIONS_REF,
      });
    }
    if (args[0] === "validate") return validateOk();
    throw Error("Unexpected CLI args: " + args.join(" "));
  };

  const { c, h } = await setupSharedNode(
    root,
    "sacramento",
    {
      state: "CA",
      hosts: ["services1.arcgis.com", "services5.arcgis.com"],
      dataGroups: ["Property Improvement"],
      sources: {
        permits_services1: {
          hosts: ["services1.arcgis.com"],
          list: list1,
          pacing,
        },
        permits_services5: {
          hosts: ["services5.arcgis.com"],
          list: list5,
          pacing,
        },
      },
    },
    fakeCli,
  );
  await advance(h, c, plan, "permits_services1");
  await advance(h, c, plan, "permits_services5");
  await drainDispatch(h);

  const page = await h.invoke<PublicationHandoffPage>(
    "PublicationHandoff",
    publicationHandoffKey("06067", "Property Improvement"),
    "listSlots",
  );
  assert.equal(page.total, 2);
  assert.equal(new Set(page.items.map((x) => x.slotId)).size, 2);
  assert.equal(new Set(page.items.map((x) => x.workId)).size, 2);
  assert.equal(new Set(page.items.map((x) => x.archive.location)).size, 2);
  assert.deepEqual(page.items.map((x) => x.producer.transformId).sort(), [
    "permits_s1",
    "permits_s5",
  ]);
});

test("HarvestFleet reconcile skips dropped transforms when dataGroups narrows at the same configCommit", async (t) => {
  const root = await tmpRoot(t, "dispatch-narrow-");
  const listPath = join(root, "pinal.csv");
  await writeFile(listPath, "parcel_id\n00101-A\n");

  let narrow = false;
  const load = async () =>
    readConfig(
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root },
        counties: {
          pinal: {
            enabled: true,
            owner: "studio",
            state: "AZ",
            hosts: ["assessor.pinal.example.org"],
            dataGroups: narrow ? ["County"] : ["County", "Tax"],
            sources: { assessor: { list: listPath, pacing } },
          },
        },
      }),
    );
  await mkdir(join(root, "progress", "owners"), { recursive: true });
  await writeOwner(join(root, "progress", "owners", "pinal.json"));

  const fakeCli: Cli = async (args) => {
    if (args[0] === "prepare" && args[1] === "--plan") {
      return {
        ok: true,
        report: {
          command: "prepare",
          operation: "plan",
          version: 1,
          config_commit: COMMIT_A,
          input: {
            state: "AZ",
            county: "Pinal",
            data_groups: narrow ? ["County"] : ["County", "Tax"],
          },
          sources: {
            assessor: { mode: "direct", host: "assessor.pinal.example.org" },
          },
          datasets: { parcel_detail: { sources: ["assessor"] } },
          transforms: narrow
            ? { county: { dataset: "parcel_detail" } }
            : {
                county: { dataset: "parcel_detail" },
                tax: { dataset: "parcel_detail" },
              },
          publications: narrow
            ? { County: ["county"] }
            : { County: ["county"], Tax: ["tax"] },
        },
      };
    }
    if (args[0] === "prepare" && args[1] === "fetch")
      return handleFakeFetch(args, (row) => row);
    throw Error("Unexpected CLI args: " + args.join(" "));
  };

  const initial = await load();
  const runtime = services(initial, "http://127.0.0.1:18080", load, {
    root,
    gate: openGate,
    resolve: async () => ({ cli: fakeCli, version: "2.11.0-test" }),
  });
  const h = createRuntimeHarness(
    runtime.definitions as unknown as ServiceDef[],
  );

  await h.invoke("HarvestFleet", "studio", "reconcile");
  const swMsg = h.sent.find((m) => m.to === "SourceWorker")!;
  h.sent.length = 0;
  await h.invoke("SourceWorker", swMsg.key, swMsg.method, swMsg.input);
  const doneMsg = h.sent.find((m) => m.method === "sourceDone")!;
  await h.invoke("HarvestFleet", "studio", "sourceDone", doneMsg.input);

  narrow = true;
  h.sent.length = 0;
  await h.invoke("HarvestFleet", "studio", "reconcile");
  assert.deepEqual(
    h.sent.filter((m) => m.to === "TransformWorker").map((m) => m.key),
    [transformWorkerKey("04021", "parcel_detail", "county", COMMIT_A)],
  );
});

const restateBinary = process.env.RESTATE_SERVER;

test(
  "real Restate server runs pass-through dispatch during blocked 2nd fetch, automatic Tax backoff retry, and multi-source assembly end to end",
  {
    skip:
      !restateBinary ||
      "joined datasets run end to end again once fetching and transforms use the county database",
    timeout: 90000,
  },
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), "dispatch-restate-"));
    const { port, ingress, admin } = await startRestate(
      t,
      restateBinary!,
      root,
    );
    let app: Awaited<ReturnType<typeof start>> | undefined;
    t.after(async () => {
      await app?.close();
    });

    const secondStarted = Promise.withResolvers<void>();
    const releaseSecond = Promise.withResolvers<void>();
    const gateServer = createHttpServer((_req, res) => {
      secondStarted.resolve();
      void releaseSecond.promise.then(() => {
        res.writeHead(200);
        res.end("ok");
      });
    });
    gateServer.listen(0, "127.0.0.1");
    await once(gateServer, "listening");
    const gatePort = (gateServer.address() as { port: number }).port;
    t.after(() => {
      releaseSecond.resolve();
      gateServer.close();
    });

    const pinalCsv = join(root, "pinal.csv");
    const hillsAssessorCsv = join(root, "hills-assessor.csv");
    const hillsPermitsCsv = join(root, "hills-permits.csv");
    await writeFile(pinalCsv, "parcel_id\n00101-A\n00102-B\n");
    await writeFile(hillsAssessorCsv, "parcel_id\n00501\n");
    await writeFile(hillsPermitsCsv, "parcel_id\n00501\n");

    const taxFailMarker = join(root, "tax-failed-once");
    const planReports = {
      pinal: {
        command: "prepare",
        operation: "plan",
        version: 1,
        config_commit: COMMIT_A,
        input: {
          state: "AZ",
          county: "Pinal",
          data_groups: ["County", "Tax", "Sales History"],
        },
        sources: {
          assessor: { mode: "direct", host: "assessor.pinal.example.org" },
        },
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
      },
      hillsborough: {
        command: "prepare",
        operation: "plan",
        version: 1,
        config_commit: COMMIT_B,
        input: { state: "FL", county: "Hillsborough", data_groups: ["Tax"] },
        sources: {
          assessor: { mode: "direct", host: "assessor.hills.example.org" },
          permits: { mode: "direct", host: "permits.hills.example.org" },
        },
        datasets: {
          parcel_enriched: {
            sources: ["assessor", "permits"],
            assemble: "by_parcel",
          },
        },
        transforms: { tax: { dataset: "parcel_enriched" } },
        publications: { Tax: ["tax"] },
      },
    };

    const fakeCliPath = join(root, "fake-cli.mjs");
    await writeFile(
      fakeCliPath,
      `#!/usr/bin/env node
import { createHash } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
const args = process.argv.slice(2);
if (args[0] === "--version") { process.stdout.write("elephant-cli 2.11.0\\n"); process.exit(0); }
const flag = (k) => args[args.indexOf(k) + 1];
const sha = (s) => createHash("sha256").update(s).digest("hex");
const plans = ${JSON.stringify(planReports)};
if (args[1] === "prepare" && args[2] === "--plan") {
  process.stdout.write(JSON.stringify(plans[flag("--county")]));
  process.exit(0);
}
if (args[1] === "prepare" && args[2] === "fetch") {
  const raw = readFileSync(flag("--input"), "utf8");
  if (raw.includes("00102-B")) await fetch("http://127.0.0.1:${gatePort}/");
  writeFileSync(flag("--output-zip"), raw);
  process.stdout.write(JSON.stringify({ command: "prepare", operation: "fetch" }));
  process.exit(0);
}
if (args[1] === "prepare" && args[2] === "assemble") {
  const inputsPath = flag("--inputs");
  const outDir = flag("--output");
  const manifest = JSON.parse(readFileSync(inputsPath, "utf8"));
  const digest = sha("00501");
  const rel = "records/" + digest.slice(0, 2) + "/" + digest + ".zip";
  mkdirSync(join(outDir, "records", digest.slice(0, 2)), { recursive: true });
  const payload = JSON.stringify({ record: "00501", sources: manifest.inputs.length });
  writeFileSync(join(outDir, rel), payload);
  writeFileSync(
    join(outDir, "index.jsonl"),
    JSON.stringify({
      record_key: "00501",
      archive: rel,
      archive_sha256: sha(payload),
      captures: manifest.inputs.length,
      sources: manifest.inputs.map((i) => ({ source_id: i.source_id, key: i.key, ref: i.ref ?? null, sha256: i.sha256 })),
    }) + "\\n",
  );
  process.stdout.write(JSON.stringify({
    command: "prepare",
    operation: "assemble",
    input: { state: "FL", county: "Hillsborough", dataset: "parcel_enriched", inputs: inputsPath },
    config_commit: process.env.ELEPHANT_CLI_CONFIGURATIONS_REF,
    script: {
      assembler: "by_parcel",
      step: "assemble",
      state: "FL",
      county: "Hillsborough",
      commit: process.env.ELEPHANT_CLI_CONFIGURATIONS_REF,
      path: "states/FL/Hillsborough/assemblers/by_parcel/handler.js",
      sha256: sha("by_parcel"),
    },
    output_dir: outDir,
    index: join(outDir, "index.jsonl"),
    count: 1,
    sources: { assessor: 1, permits: 1 },
  }));
  process.exit(0);
}
if (args[1] === "transform") {
  const tid = flag("--transform");
  const county = flag("--county");
  const state = flag("--state");
  const raw = readFileSync(flag("--input-zip"), "utf8");
  if (county === "pinal" && tid === "tax" && raw.includes("00102-B") && !existsSync(${JSON.stringify(taxFailMarker)})) {
    writeFileSync(${JSON.stringify(taxFailMarker)}, "1");
    process.stdout.write(JSON.stringify({ command: "transform", error: "transient tax error" }));
    process.exit(1);
  }
  const group = tid === "county" ? "County" : tid === "tax" ? "Tax" : "Sales History";
  const ds = county === "pinal" ? "parcel_detail" : "parcel_enriched";
  writeFileSync(flag("--output-zip"), "tx:" + tid + ":" + raw);
  process.stdout.write(JSON.stringify({
    command: "transform",
    mode: "handler",
    script: {
      transform: tid,
      dataset: ds,
      data_group: group,
      step: "transform",
      state,
      county,
      commit: process.env.ELEPHANT_CLI_CONFIGURATIONS_REF,
      path: "states/" + state + "/" + county + "/transforms/" + tid + "/handler.js",
      sha256: sha(tid),
    },
  }));
  process.exit(0);
}
if (args[1] === "validate") {
  process.stdout.write(JSON.stringify({ command: "validate", valid: true, error_count: 0, data_groups: 1 }));
  process.exit(0);
}
process.exit(2);
`,
    );
    await chmod(fakeCliPath, 0o755);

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
            ...pinalConfig(pinalCsv, 10),
          },
          hillsborough: {
            enabled: true,
            owner: "testnode",
            retryMs: 1000,
            state: "FL",
            hosts: ["assessor.hills.example.org", "permits.hills.example.org"],
            dataGroups: ["Tax"],
            sources: {
              assessor: {
                hosts: ["assessor.hills.example.org"],
                list: hillsAssessorCsv,
                pacing,
              },
              permits: {
                hosts: ["permits.hills.example.org"],
                list: hillsPermitsCsv,
                pacing,
              },
            },
          },
        },
      }),
    );

    const realCli = elephantCli(fakeCliPath);
    app = await start({
      config: configPath,
      admin,
      ingress,
      port: port + 3,
      interval: 150,
      serviceOptions: {
        root,
        resolve: async () => ({ cli: realCli, version: "2.11.0-local" }),
      },
    });

    const getOutputs = (fips: string, group: string, commit: string) =>
      fetch(
        `${ingress}/PublicationHandoff/${publicationHandoffKey(fips, group)}/listOutputs`,
        {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ configCommit: commit }),
        },
      )
        .then((res) =>
          res.ok ? (res.json() as Promise<PublicationHandoffPage>) : null,
        )
        .catch(() => null);

    await secondStarted.promise;
    let midDone = false;
    for (let i = 0; i < 150; i++) {
      const [cOut, tOut, sOut] = await Promise.all([
        getOutputs("04021", "County", COMMIT_A),
        getOutputs("04021", "Tax", COMMIT_A),
        getOutputs("04021", "Sales History", COMMIT_A),
      ]);
      if (cOut?.total === 1 && tOut?.total === 1 && sOut?.total === 1) {
        midDone = true;
        break;
      }
      await wait(100);
    }
    assert.equal(
      midDone,
      true,
      "all 3 pass-through branches must complete record #1 while fetch #2 is blocked",
    );

    releaseSecond.resolve();
    let allDone = false;
    for (let i = 0; i < 200; i++) {
      const [pC, pT, pS, hT, hDs] = await Promise.all([
        getOutputs("04021", "County", COMMIT_A),
        getOutputs("04021", "Tax", COMMIT_A),
        getOutputs("04021", "Sales History", COMMIT_A),
        getOutputs("12057", "Tax", COMMIT_B),
        fetch(
          `${ingress}/DatasetTracker/${datasetTrackerKey("12057", "parcel_enriched", COMMIT_B)}/status`,
        )
          .then((res) =>
            res.ok
              ? (res.json() as Promise<DatasetTrackerStatus | null>)
              : null,
          )
          .catch(() => null),
      ]);
      if (
        pC?.total === 2 &&
        pT?.total === 2 &&
        pS?.total === 2 &&
        hT?.total === 1 &&
        hDs?.assembly?.status === "completed"
      ) {
        allDone = true;
        break;
      }
      await wait(100);
    }
    assert.equal(allDone, true);

    const slots = await fetch(
      `${ingress}/PublicationHandoff/${publicationHandoffKey("04021", "County")}/listSlots`,
      {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: "{}",
        signal: AbortSignal.timeout(5000),
      },
    );
    assert.equal(slots.status, 200);
    const { items } = (await slots.json()) as PublicationHandoffPage;
    assert.equal(new Set(items.map((item) => item.slotId)).size, 2);

    const hillsKey = datasetTrackerKey("12057", "parcel_enriched", COMMIT_B);
    for (const src of ["assessor", "permits"]) {
      const srcPage = (await fetch(
        `${ingress}/DatasetTracker/${hillsKey}/listSourceInputs`,
        {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ sourceId: src }),
        },
      ).then((res) => res.json())) as { archiveIds: string[] };
      const arc = (await fetch(
        `${ingress}/InputArchive/${srcPage.archiveIds[0]}/status`,
      ).then((res) => res.json())) as InputArchiveStatus;
      assert.equal(arc.cleanupEligible, true);
    }
  },
);

const smokeCliBin = process.env.ELEPHANT_CLI_BIN;
const smokeSchemaDir = process.env.ELEPHANT_SCHEMA_CACHE_DIR;

test(
  "pinned offline real elephant-cli smoke exercises multi-source prepare assemble -> transform -> validate -> durable handoff and deterministic replay",
  {
    skip:
      !smokeCliBin ||
      !smokeSchemaDir ||
      "joined datasets run end to end again once fetching and transforms use the county database",
    timeout: 60000,
  },
  async (t) => {
    const root = await tmpRoot(t, "dispatch-cli-smoke-");
    const pin = "a5".repeat(20);
    const snap = join(root, ".elephant-cli", "cli-configurations", pin);
    const countyDir = join(snap, "states", "FL", "Duval");
    await mkdir(join(countyDir, "sources", "roll", "prepare"), {
      recursive: true,
    });
    await mkdir(join(countyDir, "sources", "sales", "prepare"), {
      recursive: true,
    });
    await mkdir(join(countyDir, "assemblers", "match"), { recursive: true });
    await mkdir(join(countyDir, "transforms", "property"), { recursive: true });
    await writeFile(join(snap, ".complete"), pin);
    await writeFile(join(snap, ".cache-version"), "2");
    await writeFile(
      join(countyDir, "manifest.yaml"),
      `version: 1
sources:
  roll: {mode: bulk, host: roll.example.org}
  sales: {mode: bulk, host: sales.example.org}
datasets:
  dossier: {sources: [roll, sales], assemble: match}
transforms:
  property: {dataset: dossier}
publications:
  County: [property]
`,
    );
    for (const s of ["roll", "sales"]) {
      await writeFile(
        join(countyDir, "sources", s, "prepare", "handler.js"),
        `export function fetch(){ throw Error("offline smoke only"); }`,
      );
    }
    await writeFile(
      join(countyDir, "assemblers", "match", "handler.js"),
      `const ALLOWED_PARAMS = new Set(["tax_year", "sales_file_date"]);
export async function assemble({emit,tools,sources,params}) {
  if (!params || typeof params !== "object") throw Error("missing assembly params");
  for (const k of Object.keys(params)) {
    if (!ALLOWED_PARAMS.has(k)) throw Error("unexpected assembly param: " + k);
  }
  if (params.tax_year !== 2026 || params.sales_file_date !== "2026-09-18")
    throw Error("wrong assembly params: " + JSON.stringify(params));
  const a = sources.roll[0].captures[0];
  const b = sources.sales[0].captures[0];
  const key = JSON.parse(tools.readText(a)).parcel_id;
  if (key !== JSON.parse(tools.readText(b)).parcel_id) throw Error("parcel mismatch");
  await emit({ record_key: key, captures: [{ from: a }, { from: b }] });
}`,
    );
    await writeFile(
      join(countyDir, "transforms", "property", "handler.js"),
      `export async function handler({map,readCapture,writeJson,writeRelationship}) {
  const pid = map("roll--detail", ["parcel_id"], { entity: "property", field: "parcel_identifier" });
  if (JSON.parse(await readCapture("sales--detail")).parcel_id !== pid) throw Error("wrong parcel");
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

    const plan: CountyPlan = {
      version: 1,
      configCommit: pin,
      state: "FL",
      county: "duval",
      scriptCounty: "Duval",
      fips: "12031",
      dataGroups: ["County"],
      sources: {
        roll: { mode: "bulk", host: "roll.example.org" },
        sales: { mode: "bulk", host: "sales.example.org" },
      },
      datasets: { dossier: { sources: ["roll", "sales"], assemble: "match" } },
      transforms: { property: { dataset: "dossier" } },
      publications: { County: ["property"] },
    };

    const realCli = elephantCli(smokeCliBin!);
    const smokeEnv: NodeJS.ProcessEnv = {
      HOME: root,
      ELEPHANT_CLI_CONFIGURATIONS: "",
      ELEPHANT_SCHEMA_CACHE_DIR: smokeSchemaDir!,
      ELEPHANT_OFFLINE: "1",
    };
    const hybridCli: Cli = async (args, timeout, env) => {
      if (args[0] === "prepare" && args[1] === "fetch") {
        const src = cliFlag(args, "--source");
        const fetchParams = JSON.parse(
          await readFile(cliFlag(args, "--params"), "utf8"),
        ) as Record<string, unknown>;
        assert.deepEqual(fetchParams, {
          url: `https://${src}.example.org/bulk.zip`,
        });
        const z = new AdmZip();
        const cap = {
          name: "detail",
          path: "captures/detail.json",
          type: "json",
          request: { method: "GET", url: `https://${src}.example.org/record` },
        };
        z.addFile(
          "captures.json",
          Buffer.from(JSON.stringify({ version: 2, captures: [cap] })),
        );
        z.addFile(
          cap.path,
          Buffer.from(JSON.stringify({ parcel_id: "0000060030R", feed: src })),
        );
        await writeFile(cliFlag(args, "--output-zip"), z.toBuffer());
        return { ok: true, report: { command: "prepare", operation: "fetch" } };
      }
      if (args[0] === "prepare" && args[1] === "assemble") {
        assert.equal(cliFlag(args, "--timeout-ms"), "2400000");
        assert.equal(timeout, 2460000);
      }
      return realCli(args, timeout, { ...smokeEnv, ...env });
    };

    let failHandoffOnce = true;
    const { c, h } = await setupSharedNode(
      root,
      "duval",
      {
        state: "FL",
        hosts: ["roll.example.org", "sales.example.org"],
        dataGroups: ["County"],
        params: { url: "https://roll.example.org/bulk.zip" },
        publish: { enabled: false, timeoutMs: 60000 },
        sources: {
          roll: { hosts: ["roll.example.org"], pacing },
          sales: {
            hosts: ["sales.example.org"],
            params: { url: "https://sales.example.org/bulk.zip" },
            pacing,
          },
        },
        assembly: {
          dossier: {
            params: { tax_year: 2026, sales_file_date: "2026-09-18" },
            timeoutMs: 2400000,
          },
        },
      },
      hybridCli,
      {
        beforeInvoke: (service, _key, method) => {
          if (
            service === "PublicationHandoff" &&
            method === "recordOutput" &&
            failHandoffOnce
          ) {
            failHandoffOnce = false;
            throw Error("simulated crash after real CLI put before handoff");
          }
        },
      },
    );

    await advance(h, c, plan, "roll");
    await advance(h, c, plan, "sales");
    await assert.rejects(
      () => drainDispatch(h, { maxSteps: 100 }),
      /simulated crash after real CLI put/,
    );
    await wake(h, c, plan, "dossier", "property", "County");
    await drainDispatch(h, { maxSteps: 100 });

    const dsKey = datasetTrackerKey("12031", "dossier", pin);
    const ds = await trackerStatus(h, dsKey);
    assert.equal(ds.assembly?.status, "completed");
    assert.equal(ds.counts.readyRecords, 1);
    assert.equal(ds.counts.transforms.property.completed, 1);

    const out = await outputsPage(h, "12031", "County", pin);
    assert.equal(out.total, 1);
    assert.equal(out.items[0].lineage.recordKey, "0000060030R");
    assert.equal(out.items[0].lineage.inputKind, "assembled");
    assert.equal(out.items[0].lineage.assembler, "match");
    assert.equal(out.items[0].configCommit, pin);
  },
);
