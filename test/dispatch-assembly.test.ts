import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer as createHttpServer } from "node:http";
import {
  chmod,
  lstat,
  mkdir,
  mkdtemp,
  readFile,
  rm,
  symlink,
  writeFile,
} from "node:fs/promises";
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
  assembleConsumerId,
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
  cliFlag,
  COMMIT_A,
  COMMIT_B,
  createRuntimeHarness,
  fakeAssembleReport,
  fakeTransformReport,
  handleFakeFetch,
  openGate,
  pacing,
  pinalConfig,
  pinalPlan,
  setupSharedNode,
  sha256,
  startRestate,
  validateOk,
  type ServiceDef,
} from "./shared-input-harness.ts";

const SHA_1 = "1".repeat(64);
const SHA_2 = "2".repeat(64);
const SHA_3 = "3".repeat(64);
const SCRIPT_SHA_1 = "4".repeat(64);
const SCRIPT_SHA_2 = "5".repeat(64);
const MAX_TEST_BACKOFF_STEP = 86400000;

const sacCounty: CanonicalCounty = {
  state: "CA",
  county: "Sacramento",
  scriptCounty: "sacramento",
  fips: "06067",
};

type Harness = ReturnType<typeof createRuntimeHarness>;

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

const outputsCount = async (
  h: Harness,
  fips: string,
  group: string,
  configCommit: string,
) => (await outputsPage(h, fips, group, configCommit)).total;

const archiveStatus = (h: Harness, archiveId: string) =>
  h.invoke<InputArchiveStatus>("InputArchive", archiveId, "status");

const trackerStatus = (h: Harness, dsKey: string) =>
  h.invoke<DatasetTrackerStatus>("DatasetTracker", dsKey, "status");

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

async function drainDispatch(
  h: Harness,
  { maxSteps = 200, includeDelayed = false } = {},
) {
  let steps = 0;
  while (steps < maxSteps) {
    const idx = h.sent.findIndex(
      (m) =>
        (m.to === "TransformWorker" || m.to === "DatasetAssembler") &&
        (includeDelayed || !m.delayMs),
    );
    if (idx === -1) break;
    const [msg] = h.sent.splice(idx, 1);
    steps++;
    await h.invoke(msg.to, msg.key, msg.method, msg.input);
  }
  return steps;
}

async function writeFakeAssemblyOutput(
  outDir: string,
  records: {
    recordKey: string;
    payload: string;
    sources: {
      source_id: string;
      key: string;
      ref: string | null;
      sha256: string;
    }[];
  }[],
) {
  await mkdir(outDir, { recursive: true });
  const lines: string[] = [];
  for (const rec of records) {
    const digest = sha256(rec.recordKey);
    const rel = `records/${digest.slice(0, 2)}/${digest}.zip`;
    await mkdir(join(outDir, "records", digest.slice(0, 2)), {
      recursive: true,
    });
    await writeFile(join(outDir, rel), rec.payload);
    lines.push(
      JSON.stringify({
        record_key: rec.recordKey,
        archive: rel,
        archive_sha256: sha256(rec.payload),
        captures: rec.sources.length,
        sources: rec.sources,
      }),
    );
  }
  await writeFile(
    join(outDir, "index.jsonl"),
    lines.length ? lines.join("\n") + "\n" : "",
  );
}

const duvalBulkPlan = (configCommit = COMMIT_A): CountyPlan => ({
  version: 1,
  configCommit,
  state: "FL",
  county: "duval",
  scriptCounty: "duval",
  fips: "12031",
  dataGroups: ["County"],
  sources: { county_roll: { mode: "bulk", host: "roll.duval.example.org" } },
  datasets: {
    parcel_roll: { sources: ["county_roll"], assemble: "split_roll" },
  },
  transforms: { property: { dataset: "parcel_roll" } },
  publications: { County: ["property"] },
});

const duvalBulkCounty = (retryMs = 1000) => ({
  retryMs,
  state: "FL",
  hosts: ["roll.duval.example.org"],
  dataGroups: ["County"],
  sources: { county_roll: { hosts: ["roll.duval.example.org"], pacing } },
});

test("PublicationHandoff persists durable, idempotent, producer-distinct and pin-isolated outputs for 3.6", async () => {
  const h = createRuntimeHarness([
    inputArchive,
    datasetTracker,
    publicationHandoff,
  ] as unknown as ServiceDef[]);
  const key = publicationHandoffKey("06067", "Property Improvement");
  assert.equal(key, "06067~property_improvement");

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

  const first = await h.invoke<{
    created: boolean;
    record: ValidatedOutputRecord;
  }>("PublicationHandoff", key, "recordOutput", out1);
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

  const replay = await h.invoke<{
    created: boolean;
    record: ValidatedOutputRecord;
  }>("PublicationHandoff", key, "recordOutput", out1);
  assert.equal(replay.created, false);
  assert.deepEqual(replay.record, first.record);

  await assert.rejects(
    () =>
      h.invoke("PublicationHandoff", key, "recordOutput", {
        ...out1,
        archive: { ...out1.archive, sha256: SHA_2 },
      }),
    /Conflicting/,
  );

  const second = await h.invoke<{
    created: boolean;
    record: ValidatedOutputRecord;
  }>("PublicationHandoff", key, "recordOutput", {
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

  const replacement = await h.invoke<{
    created: boolean;
    record: ValidatedOutputRecord;
  }>("PublicationHandoff", key, "recordOutput", {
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

  const pageA = await outputsPage(
    h,
    "06067",
    "Property Improvement",
    COMMIT_A,
    0,
    10,
  );
  assert.equal(pageA.total, 2);
  assert.deepEqual(
    pageA.items.map((x) => x.producer.transformId),
    ["permits_s1", "permits_s5"],
  );
  assert.ok(pageA.items.every((x) => x.configCommit === COMMIT_A));

  const pageB = await outputsPage(
    h,
    "06067",
    "Property Improvement",
    COMMIT_B,
    0,
    10,
  );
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
    () =>
      h.invoke("PublicationHandoff", key, "recordOutput", {
        ...out1,
        configCommit: COMMIT_B,
      }),
    /location mismatch/,
  );
});

test("pass-through dispatches all selected transform branches immediately while the second fetch is blocked", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "dispatch-pt-"));
  t.after(() => rm(root, { recursive: true, force: true }));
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
  const advancePromise = h.invoke("SourceWorker", "pinal~assessor", "advance", {
    c,
    plan,
    sourceId: "assessor",
  });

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
  const root = await mkdtemp(join(tmpdir(), "dispatch-tax-retry-"));
  t.after(() => rm(root, { recursive: true, force: true }));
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
            valid: false,
            error_count: 1,
            data_groups: 0,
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

  await h.invoke("SourceWorker", "pinal~assessor", "advance", {
    c,
    plan,
    sourceId: "assessor",
  });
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

  // Attempt 2: transform passes, validate fails -> nothing committed to ArtifactStore or handoff.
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

  // Attempt 3: validates & commits artifact, crashes before PublicationHandoff -> NOT completed.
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

  // Recovery wake completes handoff idempotently and releases InputArchive with zero refetch.
  await h.invoke("TransformWorker", taxBranchKey, "wake", {
    c,
    plan,
    datasetId: "parcel_detail",
    transformId: "tax",
    publicationGroup: "Tax",
  });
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

test("due retry keeps the forward wake chain alive for remaining ready records without waiting for fleet reconcile", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "dispatch-retry-chain-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const listPath = join(root, "pinal.csv");
  await writeFile(listPath, "parcel_id\nP-1\nP-2\nP-3\nP-4\n");

  const plan: CountyPlan = {
    ...pinalPlan(COMMIT_A),
    dataGroups: ["Tax"],
    transforms: { tax: { dataset: "parcel_detail" } },
    publications: { Tax: ["tax"] },
  };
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
      sources: { assessor: { list: listPath, batchSize: 10, pacing } },
    },
    fakeCli,
  );
  await h.invoke("SourceWorker", "pinal~assessor", "advance", {
    c,
    plan,
    sourceId: "assessor",
  });

  // Simulate a single wake (like an assembled commit page) instead of 4 per-record wakes.
  const oneWake = h.sent.find((m) => m.to === "TransformWorker")!;
  h.sent.length = 0;
  await h.invoke(oneWake.to, oneWake.key, oneWake.method, oneWake.input); // P-1 fails

  // Advance clock past retryMs BEFORE the chained wake runs so the chained wake picks the due retry first!
  h.advanceClock(1000);
  await drainDispatch(h, { maxSteps: 20 });

  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
  const ds = await trackerStatus(h, dsKey);
  assert.equal(ds.counts.transforms.tax.completed, 4);
  assert.equal(ds.counts.transforms.tax.ready, 0);
});

test("transform retry overflow (> 50 failures) does not hot-loop, advances past failing items, and sweeps overflow once slots free up", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "dispatch-overflow-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const total = 53;
  const rows = Array.from({ length: total }, (_, i) => `P-${i + 1}`);
  const listPath = join(root, "pinal.csv");
  await writeFile(listPath, ["parcel_id", ...rows].join("\n") + "\n");

  const plan: CountyPlan = {
    ...pinalPlan(COMMIT_A),
    dataGroups: ["Tax"],
    transforms: { tax: { dataset: "parcel_detail" } },
    publications: { Tax: ["tax"] },
  };
  let failAllExceptLast = true;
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
      sources: { assessor: { list: listPath, batchSize: 100, pacing } },
    },
    fakeCli,
  );
  await h.invoke("SourceWorker", "pinal~assessor", "advance", {
    c,
    plan,
    sourceId: "assessor",
  });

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

  failAllExceptLast = false;
  h.advanceClock(2000);
  await drainDispatch(h, { includeDelayed: true, maxSteps: 200 });
  const dsDone = await trackerStatus(h, dsKey);
  assert.equal(dsDone.counts.transforms.tax.completed, total);
  assert.equal(dsDone.counts.transforms.tax.failed, 0);
});

test("two independent producer feeds with identical local record IDs deliver distinct handoffs to one canonical county/group", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "dispatch-sac-"));
  t.after(() => rm(root, { recursive: true, force: true }));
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
  await h.invoke("SourceWorker", "sacramento~permits_services1", "advance", {
    c,
    plan,
    sourceId: "permits_services1",
  });
  await h.invoke("SourceWorker", "sacramento~permits_services5", "advance", {
    c,
    plan,
    sourceId: "permits_services5",
  });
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

test("explicit multi-source assembly waits for all prerequisites, pages inputs/outputs > 1 page, dispatches transforms, and acknowledges inputs only after completion", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "dispatch-asm-multi-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const count = 30;
  const rows = Array.from(
    { length: count },
    (_, i) => `P-${String(i + 1).padStart(4, "0")}`,
  );
  const assessorCsv = join(root, "assessor.csv");
  const permitsCsv = join(root, "permits.csv");
  await writeFile(assessorCsv, ["parcel_id", ...rows].join("\n") + "\n");
  await writeFile(permitsCsv, ["parcel_id", ...rows].join("\n") + "\n");

  const plan: CountyPlan = {
    version: 1,
    configCommit: COMMIT_A,
    state: "FL",
    county: "hillsborough",
    scriptCounty: "hillsborough",
    fips: "12057",
    dataGroups: ["Tax", "Sales History"],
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
    transforms: {
      tax: { dataset: "parcel_enriched" },
      sales_history: { dataset: "parcel_enriched" },
    },
    publications: { Tax: ["tax"], "Sales History": ["sales_history"] },
  };

  let assembleCalls = 0;
  const observed: {
    manifest?: {
      version: number;
      config_commit: string;
      inputs: {
        source_id: string;
        key: string;
        archive: string;
        ref?: string;
        sha256?: string;
      }[];
    };
  } = {};

  const fakeCli: Cli = async (args, _timeout, env) => {
    if (args[0] === "prepare" && args[1] === "fetch")
      return handleFakeFetch(args, (raw, src) =>
        JSON.stringify({ src, row: JSON.parse(raw) }),
      );
    if (args[0] === "prepare" && args[1] === "assemble") {
      assembleCalls++;
      assert.equal(env?.ELEPHANT_CLI_CONFIGURATIONS_REF, COMMIT_A);
      const inputsPath = cliFlag(args, "--inputs");
      const outDir = cliFlag(args, "--output");
      const manifest = JSON.parse(await readFile(inputsPath, "utf8"));
      observed.manifest = manifest;
      const inputsDir = join(inputsPath, "..");
      const byParcel = new Map<
        string,
        { source_id: string; key: string; ref: string | null; sha256: string }[]
      >();
      for (const entry of manifest.inputs) {
        const body = await readFile(join(inputsDir, entry.archive), "utf8");
        assert.equal(sha256(body), entry.sha256);
        const pid = JSON.parse(body).row.parcel_id as string;
        const list = byParcel.get(pid) ?? [];
        list.push({
          source_id: entry.source_id,
          key: entry.key,
          ref: entry.ref ?? null,
          sha256: entry.sha256,
        });
        byParcel.set(pid, list);
      }
      const records = [...byParcel.entries()].map(([recordKey, sources]) => ({
        recordKey,
        payload: JSON.stringify({ recordKey, count: sources.length }),
        sources,
      }));
      await writeFakeAssemblyOutput(outDir, records);
      return fakeAssembleReport({
        state: "FL",
        county: "Hillsborough",
        dataset: "parcel_enriched",
        assembler: "by_parcel",
        inputsPath,
        outDir,
        commit: COMMIT_A,
        count: records.length,
        sources: { assessor: count, permits: count },
      });
    }
    if (args[0] === "transform") {
      const tid = cliFlag(args, "--transform");
      await writeFile(
        cliFlag(args, "--output-zip"),
        `tx:${tid}:${await readFile(cliFlag(args, "--input-zip"), "utf8")}`,
      );
      return fakeTransformReport({
        transform: tid,
        dataset: "parcel_enriched",
        dataGroup: tid === "tax" ? "Tax" : "Sales History",
        state: "FL",
        county: "Hillsborough",
        commit: env?.ELEPHANT_CLI_CONFIGURATIONS_REF,
      });
    }
    if (args[0] === "validate") return validateOk();
    throw Error("Unexpected CLI args: " + args.join(" "));
  };

  const { c, h } = await setupSharedNode(
    root,
    "hillsborough",
    {
      state: "FL",
      hosts: ["assessor.hills.example.org", "permits.hills.example.org"],
      dataGroups: ["Tax", "Sales History"],
      sources: {
        assessor: {
          hosts: ["assessor.hills.example.org"],
          list: assessorCsv,
          batchSize: 50,
          pacing,
        },
        permits: {
          hosts: ["permits.hills.example.org"],
          list: permitsCsv,
          batchSize: 50,
          pacing,
        },
      },
    },
    fakeCli,
  );

  await h.invoke("SourceWorker", "hillsborough~assessor", "advance", {
    c,
    plan,
    sourceId: "assessor",
  });
  await drainDispatch(h);
  assert.equal(assembleCalls, 0);

  const dsKey = datasetTrackerKey("12057", "parcel_enriched", COMMIT_A);
  const dsHalf = await trackerStatus(h, dsKey);
  assert.equal(dsHalf.assemblyReady, false);
  assert.deepEqual(dsHalf.missingSources, ["permits"]);

  await h.invoke("SourceWorker", "hillsborough~permits", "advance", {
    c,
    plan,
    sourceId: "permits",
  });
  await drainDispatch(h, { maxSteps: 500 });

  assert.equal(assembleCalls, 1);
  assert.equal(observed.manifest?.version, 1);
  assert.equal(observed.manifest?.config_commit, COMMIT_A);
  assert.equal(observed.manifest?.inputs.length, count * 2);
  assert.ok(
    observed.manifest?.inputs.every(
      (i) =>
        i.key.startsWith("r-") &&
        i.ref?.startsWith("artifacts/v1/") &&
        i.sha256,
    ),
  );

  const dsDone = await trackerStatus(h, dsKey);
  assert.equal(dsDone.assembly?.status, "completed");
  assert.deepEqual(dsDone.assembly?.snapshotCounts, {
    assessor: count,
    permits: count,
  });
  assert.equal(dsDone.counts.readyRecords, count);
  assert.equal(dsDone.counts.transforms.tax.completed, count);
  assert.equal(dsDone.counts.transforms.sales_history.completed, count);

  for (const src of ["assessor", "permits"]) {
    const page = await h.invoke<{ archiveIds: string[] }>(
      "DatasetTracker",
      dsKey,
      "listSourceInputs",
      { sourceId: src, offset: 0, limit: 100 },
    );
    assert.equal(page.archiveIds.length, count);
    for (const id of page.archiveIds) {
      const arc = await archiveStatus(h, id);
      assert.equal(arc.cleanupEligible, true);
      assert.equal(
        arc.consumers[assembleConsumerId("parcel_enriched")].status,
        "completed",
      );
    }
  }

  for (const group of ["Tax", "Sales History"]) {
    const out = await outputsPage(h, "12057", group, COMMIT_A);
    assert.equal(out.total, count);
    assert.ok(
      out.items.every(
        (item) =>
          item.lineage.inputKind === "assembled" &&
          item.lineage.assembler === "by_parcel",
      ),
    );
  }
});

test("single-source bulk split assembly pages > 100 assembled records (> MAX_PAGE_LIMIT) through transforms and handoff", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "dispatch-asm-split-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const totalSplit = 105;
  const plan = duvalBulkPlan(COMMIT_A);

  const fakeCli: Cli = async (args, _timeout, env) => {
    if (args[0] === "prepare" && args[1] === "fetch")
      return handleFakeFetch(args, () => "bulk-roll-bytes");
    if (args[0] === "prepare" && args[1] === "assemble") {
      const inputsPath = cliFlag(args, "--inputs");
      const outDir = cliFlag(args, "--output");
      const src = JSON.parse(await readFile(inputsPath, "utf8")).inputs[0];
      const records = Array.from({ length: totalSplit }, (_, i) => ({
        recordKey: `000${String(i + 1).padStart(4, "0")}R`,
        payload: `split-record-${i + 1}`,
        sources: [
          {
            source_id: src.source_id,
            key: src.key,
            ref: src.ref ?? null,
            sha256: src.sha256,
          },
        ],
      }));
      await writeFakeAssemblyOutput(outDir, records);
      return fakeAssembleReport({
        state: "FL",
        county: "Duval",
        dataset: "parcel_roll",
        assembler: "split_roll",
        inputsPath,
        outDir,
        commit: COMMIT_A,
        count: totalSplit,
        sources: { county_roll: 1 },
      });
    }
    if (args[0] === "transform") {
      await writeFile(
        cliFlag(args, "--output-zip"),
        `tx:${await readFile(cliFlag(args, "--input-zip"), "utf8")}`,
      );
      return fakeTransformReport({
        transform: "property",
        dataset: "parcel_roll",
        dataGroup: "County",
        state: "FL",
        county: "Duval",
        commit: env?.ELEPHANT_CLI_CONFIGURATIONS_REF,
      });
    }
    if (args[0] === "validate") return validateOk();
    throw Error("Unexpected CLI args: " + args.join(" "));
  };

  const { c, h } = await setupSharedNode(
    root,
    "duval",
    duvalBulkCounty(),
    fakeCli,
  );
  await h.invoke("SourceWorker", "duval~county_roll", "advance", {
    c,
    plan,
    sourceId: "county_roll",
  });
  await drainDispatch(h, { maxSteps: 500 });

  const dsKey = datasetTrackerKey("12031", "parcel_roll", COMMIT_A);
  const ds = await trackerStatus(h, dsKey);
  assert.equal(ds.assembly?.status, "completed");
  assert.equal(ds.counts.readyRecords, totalSplit);
  assert.equal(ds.counts.transforms.property.completed, totalSplit);

  const p1 = await outputsPage(h, "12031", "County", COMMIT_A, 0, 100);
  assert.equal(p1.total, totalSplit);
  assert.equal(p1.items.length, 100);
  assert.equal(p1.nextOffset, 100);
  const p2 = await outputsPage(h, "12031", "County", COMMIT_A, 100, 100);
  assert.equal(p2.items.length, 5);
  assert.equal(p2.nextOffset, null);

  const bulkArcId = (
    await h.invoke<{ archiveIds: string[] }>(
      "DatasetTracker",
      dsKey,
      "listSourceInputs",
      { sourceId: "county_roll", offset: 0, limit: 10 },
    )
  ).archiveIds[0];
  assert.equal((await archiveStatus(h, bulkArcId)).cleanupEligible, true);
});

test("invalid assembly and transform CLI responses never release inputs, clean up failed runDirs, and retry in a fresh output dir", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "dispatch-invalid-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const plan = duvalBulkPlan(COMMIT_A);

  const modes = [
    "wrong_commit",
    "wrong_count",
    "non_string_key",
    "path_traversal",
    "symlink_archive",
    "sha_mismatch",
    "foreign_source",
    "ok",
  ] as const;
  let modeIdx = 0;
  const outputDirs: string[] = [];
  let badTransformPinOnce = true;

  const fakeCli: Cli = async (args, _timeout, env) => {
    if (args[0] === "prepare" && args[1] === "fetch")
      return handleFakeFetch(args, () => "bulk-source");
    if (args[0] === "prepare" && args[1] === "assemble") {
      const mode = modes[modeIdx++];
      const inputsPath = cliFlag(args, "--inputs");
      const outDir = cliFlag(args, "--output");
      outputDirs.push(outDir);
      const src = JSON.parse(await readFile(inputsPath, "utf8")).inputs[0];
      await mkdir(join(outDir, "records", "aa"), { recursive: true });
      const recFile = join(outDir, "records", "aa", "rec.zip");
      const validSrc = {
        source_id: src.source_id,
        key: src.key,
        ref: src.ref ?? null,
        sha256: src.sha256,
      };
      if (mode === "symlink_archive") {
        const outside = join(root, "outside.zip");
        await writeFile(outside, "escaped");
        await symlink(outside, recFile);
        await writeFile(
          join(outDir, "index.jsonl"),
          JSON.stringify({
            record_key: "R-1",
            archive: "records/aa/rec.zip",
            archive_sha256: sha256("escaped"),
            captures: 1,
            sources: [validSrc],
          }) + "\n",
        );
      } else if (mode === "path_traversal") {
        await writeFile(join(root, "escape.zip"), "escaped");
        await writeFile(
          join(outDir, "index.jsonl"),
          JSON.stringify({
            record_key: "R-1",
            archive: "records/../../escape.zip",
            archive_sha256: sha256("escaped"),
            captures: 1,
            sources: [validSrc],
          }) + "\n",
        );
      } else {
        await writeFile(recFile, "valid-record");
        await writeFile(
          join(outDir, "index.jsonl"),
          JSON.stringify({
            record_key: mode === "non_string_key" ? 12345 : "R-1",
            archive: "records/aa/rec.zip",
            archive_sha256:
              mode === "sha_mismatch" ? "0".repeat(64) : sha256("valid-record"),
            captures: 1,
            sources:
              mode === "foreign_source"
                ? [{ ...validSrc, source_id: "undeclared_source" }]
                : [validSrc],
          }) + "\n",
        );
      }
      return fakeAssembleReport({
        state: "FL",
        county: "Duval",
        dataset: "parcel_roll",
        assembler: "split_roll",
        inputsPath,
        outDir,
        commit: mode === "wrong_commit" ? COMMIT_B : COMMIT_A,
        count: mode === "wrong_count" ? 2 : 1,
        sources: { county_roll: 1 },
      });
    }
    if (args[0] === "transform") {
      await writeFile(
        cliFlag(args, "--output-zip"),
        `tx:${await readFile(cliFlag(args, "--input-zip"), "utf8")}`,
      );
      const commit = badTransformPinOnce
        ? COMMIT_B
        : env?.ELEPHANT_CLI_CONFIGURATIONS_REF;
      badTransformPinOnce = false;
      return fakeTransformReport({
        transform: "property",
        dataset: "parcel_roll",
        dataGroup: "County",
        state: "FL",
        county: "Duval",
        commit,
      });
    }
    if (args[0] === "validate") return validateOk();
    throw Error("Unexpected CLI args: " + args.join(" "));
  };

  const { c, h } = await setupSharedNode(
    root,
    "duval",
    duvalBulkCounty(1000),
    fakeCli,
  );
  await h.invoke("SourceWorker", "duval~county_roll", "advance", {
    c,
    plan,
    sourceId: "county_roll",
  });

  const dsKey = datasetTrackerKey("12031", "parcel_roll", COMMIT_A);
  const bulkArcId = (
    await h.invoke<{ archiveIds: string[] }>(
      "DatasetTracker",
      dsKey,
      "listSourceInputs",
      { sourceId: "county_roll" },
    )
  ).archiveIds[0];

  for (let i = 0; i < 7; i++) {
    await drainDispatch(h);
    const ds = await trackerStatus(h, dsKey);
    assert.equal(ds.assembly?.status, "failed", `fault ${modes[i]} must fail`);
    assert.equal(ds.counts.readyRecords, 0);
    assert.equal((await archiveStatus(h, bulkArcId)).cleanupEligible, false);
    await assert.rejects(() => lstat(join(outputDirs[i], "..")));
    h.advanceClock(MAX_TEST_BACKOFF_STEP);
    const delayed = h.sent.find(
      (m) => m.to === "DatasetAssembler" && m.delayMs,
    );
    assert.ok(delayed, `fault ${modes[i]} must schedule delayed retry`);
    h.sent.splice(h.sent.indexOf(delayed), 1);
    await h.invoke(delayed.to, delayed.key, delayed.method, delayed.input);
  }

  await drainDispatch(h);
  assert.equal(new Set(outputDirs).size, 8);
  const dsAfterAsm = await trackerStatus(h, dsKey);
  assert.equal(dsAfterAsm.assembly?.status, "completed");
  assert.equal(dsAfterAsm.counts.readyRecords, 1);
  assert.equal((await archiveStatus(h, bulkArcId)).cleanupEligible, true);
  assert.equal(dsAfterAsm.counts.transforms.property.failed, 1);
  assert.equal(await outputsCount(h, "12031", "County", COMMIT_A), 0);

  h.advanceClock(2000);
  await drainDispatch(h, { includeDelayed: true });
  assert.equal(await outputsCount(h, "12031", "County", COMMIT_A), 1);
});

test("dropped step / crash replay, page-2 commit retry without new runId, owner fencing, and narrowed dataGroups reconcile", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "dispatch-replay-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const plan = duvalBulkPlan(COMMIT_A);
  const totalRecords = 27;

  let assembleRuns = 0;
  let corruptPage2Once = true;
  let savedPage2File = "";
  let savedPage2Bytes = "";

  const fakeCli: Cli = async (args, _timeout, env) => {
    if (args[0] === "prepare" && args[1] === "fetch")
      return handleFakeFetch(args, () => "bulk-source");
    if (args[0] === "prepare" && args[1] === "assemble") {
      assembleRuns++;
      const inputsPath = cliFlag(args, "--inputs");
      const outDir = cliFlag(args, "--output");
      const src = JSON.parse(await readFile(inputsPath, "utf8")).inputs[0];
      const records = Array.from({ length: totalRecords }, (_, i) => ({
        recordKey: `K-${i + 1}`,
        payload: `rec-${i + 1}`,
        sources: [
          {
            source_id: src.source_id,
            key: src.key,
            ref: src.ref ?? null,
            sha256: src.sha256,
          },
        ],
      }));
      await writeFakeAssemblyOutput(outDir, records);
      const lastDigest = sha256(`K-${totalRecords}`);
      savedPage2File = join(
        outDir,
        "records",
        lastDigest.slice(0, 2),
        lastDigest + ".zip",
      );
      savedPage2Bytes = `rec-${totalRecords}`;
      return fakeAssembleReport({
        state: "FL",
        county: "Duval",
        dataset: "parcel_roll",
        assembler: "split_roll",
        inputsPath,
        outDir,
        commit: COMMIT_A,
        count: totalRecords,
        sources: { county_roll: 1 },
      });
    }
    if (args[0] === "transform") {
      await writeFile(
        cliFlag(args, "--output-zip"),
        `tx:${await readFile(cliFlag(args, "--input-zip"), "utf8")}`,
      );
      return fakeTransformReport({
        transform: "property",
        dataset: "parcel_roll",
        dataGroup: "County",
        state: "FL",
        county: "Duval",
        commit: env?.ELEPHANT_CLI_CONFIGURATIONS_REF,
      });
    }
    if (args[0] === "validate") return validateOk();
    throw Error("Unexpected CLI args: " + args.join(" "));
  };

  let commitPageRuns = 0;
  let crashAfterPage1Once = true;
  let crashBeforeAckOnce = true;

  const { c, h, ownerFile } = await setupSharedNode(
    root,
    "duval",
    duvalBulkCounty(1000),
    fakeCli,
    {
      beforeRun: async (service, _key, name) => {
        if (service === "DatasetAssembler" && name === "commit-page") {
          commitPageRuns++;
          if (commitPageRuns === 3 && corruptPage2Once) {
            corruptPage2Once = false;
            await writeFile(savedPage2File, "transient-mismatch");
          }
        }
      },
      afterRun: (service, _key, name) => {
        if (
          service === "DatasetAssembler" &&
          name === "commit-page" &&
          crashAfterPage1Once
        ) {
          crashAfterPage1Once = false;
          throw Error("simulated crash after commit-page before register");
        }
      },
      beforeInvoke: (service, _key, method) => {
        if (
          service === "DatasetTracker" &&
          method === "acknowledgeSourceInputs" &&
          crashBeforeAckOnce
        ) {
          crashBeforeAckOnce = false;
          throw Error("simulated crash before acknowledgeSourceInputs");
        }
      },
    },
  );
  await h.invoke("SourceWorker", "duval~county_roll", "advance", {
    c,
    plan,
    sourceId: "county_roll",
  });

  const dsKey = datasetTrackerKey("12031", "parcel_roll", COMMIT_A);
  const bulkArcId = (
    await h.invoke<{ archiveIds: string[] }>(
      "DatasetTracker",
      dsKey,
      "listSourceInputs",
      { sourceId: "county_roll" },
    )
  ).archiveIds[0];

  await assert.rejects(
    () => drainDispatch(h),
    /simulated crash after commit-page/,
  );
  assert.equal(assembleRuns, 1);
  assert.equal((await archiveStatus(h, bulkArcId)).cleanupEligible, false);

  await h.invoke("DatasetAssembler", dsKey, "run", {
    c,
    plan,
    datasetId: "parcel_roll",
  });
  await drainDispatch(h);
  assert.equal(
    h.sent.find((m) => m.to === "DatasetAssembler" && m.delayMs)?.delayMs,
    1000,
  );
  assert.equal(assembleRuns, 1);
  assert.equal((await trackerStatus(h, dsKey)).counts.readyRecords, 25);

  await writeFile(savedPage2File, savedPage2Bytes);
  h.advanceClock(1000);
  await assert.rejects(
    () => drainDispatch(h, { includeDelayed: true }),
    /simulated crash before acknowledgeSourceInputs/,
  );
  assert.equal(assembleRuns, 1);
  const dsCompleted = await trackerStatus(h, dsKey);
  assert.equal(dsCompleted.assembly?.status, "completed");
  assert.equal(dsCompleted.counts.readyRecords, totalRecords);
  assert.equal((await archiveStatus(h, bulkArcId)).cleanupEligible, false);

  await writeFile(
    ownerFile,
    JSON.stringify({ nodeId: "other-node", generation: 2 }),
  );
  await h.invoke("DatasetAssembler", dsKey, "run", {
    c,
    plan,
    datasetId: "parcel_roll",
  });
  assert.equal((await archiveStatus(h, bulkArcId)).cleanupEligible, false);

  await writeFile(
    ownerFile,
    JSON.stringify({ nodeId: "studio", generation: 1 }),
  );
  await h.invoke("DatasetAssembler", dsKey, "run", {
    c,
    plan,
    datasetId: "parcel_roll",
  });
  await drainDispatch(h, { maxSteps: 200 });
  assert.equal((await archiveStatus(h, bulkArcId)).cleanupEligible, true);
  assert.equal(
    await outputsCount(h, "12031", "County", COMMIT_A),
    totalRecords,
  );
  assert.equal(await outputsCount(h, "12031", "County", COMMIT_B), 0);
});

test("HarvestFleet reconcile skips dropped transforms when dataGroups narrows at the same configCommit", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "dispatch-narrow-"));
  t.after(() => rm(root, { recursive: true, force: true }));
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
  await writeFile(
    join(root, "progress", "owners", "pinal.json"),
    JSON.stringify({ nodeId: "studio", generation: 1 }),
  );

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
  { skip: !restateBinary, timeout: 90000 },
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
  { skip: !smokeCliBin || !smokeSchemaDir, timeout: 60000 },
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), "dispatch-cli-smoke-"));
    t.after(() => rm(root, { recursive: true, force: true }));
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
      `export async function assemble({emit,tools,sources}) {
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
        sources: {
          roll: { hosts: ["roll.example.org"], pacing },
          sales: { hosts: ["sales.example.org"], pacing },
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

    await h.invoke("SourceWorker", "duval~roll", "advance", {
      c,
      plan,
      sourceId: "roll",
    });
    await h.invoke("SourceWorker", "duval~sales", "advance", {
      c,
      plan,
      sourceId: "sales",
    });
    // First transform attempt commits real CLI output ZIP, then crashes before PublicationHandoff.
    await assert.rejects(
      () => drainDispatch(h, { maxSteps: 100 }),
      /simulated crash after real CLI put/,
    );
    // Replay re-runs real CLI transform + validate + putTransformOutput against existing key -> must match byte-for-byte!
    await h.invoke(
      "TransformWorker",
      transformWorkerKey("12031", "dossier", "property", pin),
      "wake",
      {
        c,
        plan,
        datasetId: "dossier",
        transformId: "property",
        publicationGroup: "County",
      },
    );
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
