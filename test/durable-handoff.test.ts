import { test } from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { randomInt } from "node:crypto";
import { once } from "node:events";
import { createServer, type ServerHttp2Session } from "node:http2";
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
import { setTimeout as wait } from "node:timers/promises";
import * as r from "@restatedev/restate-sdk";
import { readConfig, type SharedInputCountyConfig } from "../src/config.ts";
import type { CountyPlan } from "../src/county-plan.ts";
import {
  assembleConsumerId,
  assembledArchiveKey,
  datasetTracker,
  datasetTrackerKey,
  sourceArchiveKey,
  transformConsumerId,
  type CleanupEligibility,
  type DatasetTrackerStatus,
  type InputArchiveStatus,
  type SourceInputPage,
  type TransformWorkPage,
} from "../src/input-state.ts";
import { start } from "../src/main.ts";
import { elephantCli, type Cli } from "../src/mortgage-publish.ts";
import { services } from "../src/services.ts";

type HandlerFn = (ctx: unknown, input?: unknown) => Promise<unknown>;
type ServiceDef = { name: string; object?: Record<string, HandlerFn> };
type HarnessHooks = {
  afterRun?: (service: string, key: string, name: string) => void;
  beforeInvoke?: (service: string, key: string, method: string) => void;
};

const COMMIT_A = "a".repeat(40);
const COMMIT_B = "b".repeat(40);
const COMMIT_C = "c".repeat(40);
const openGate = () => ({
  acquire: async () => "permit",
  release: async () => {},
  challenge: async () => {},
});

function createRuntimeHarness(definitions: ServiceDef[], hooks?: HarnessHooks) {
  const byName = new Map<string, Record<string, HandlerFn>>();
  for (const def of definitions)
    if (def.object) byName.set(def.name, def.object);
  const stores = new Map<string, Map<string, unknown>>();
  const sent: { to: string; key: string; method: string; input: unknown }[] =
    [];
  let now = Date.parse("2026-12-19T10:00:00Z");

  const stateFor = (service: string, key: string) => {
    const id = service + "::" + key;
    let map = stores.get(id);
    if (!map) {
      map = new Map();
      stores.set(id, map);
    }
    return map;
  };

  const makeCtx = (service: string, key: string) => {
    const state = stateFor(service, key);
    let inRun = false;
    const guard = (op: string) => {
      if (inRun)
        throw Error(`Restate ctx.${op} must never be called inside ctx.run`);
    };
    const makeClient =
      (record: boolean) => (def: { name: string }, target: string) =>
        new Proxy(
          {},
          {
            get: (_t, method: string) => async (input: unknown) => {
              guard(record ? "objectSendClient" : "objectClient");
              if (record) {
                sent.push({ to: def.name, key: target, method, input });
                return null;
              }
              return invoke(def.name, target, method, input);
            },
          },
        );
    return {
      key,
      get: async (k: string) => {
        guard("get");
        return structuredClone(state.get(k) ?? null);
      },
      set: (k: string, v: unknown) => {
        guard("set");
        state.set(k, structuredClone(v));
      },
      clear: (k: string) => {
        guard("clear");
        state.delete(k);
      },
      stateKeys: async () => {
        guard("stateKeys");
        return [...state.keys()];
      },
      date: {
        now: async () => {
          guard("date.now");
          return now;
        },
      },
      run: async (name: string, fn: () => Promise<unknown>) => {
        guard("run");
        inRun = true;
        let out: unknown;
        try {
          out = await fn();
        } finally {
          inRun = false;
        }
        hooks?.afterRun?.(service, key, name);
        return out;
      },
      objectClient: makeClient(false),
      objectSendClient: makeClient(true),
    };
  };

  async function invoke<T = unknown>(
    service: string,
    key: string,
    method: string,
    input?: unknown,
  ): Promise<T> {
    hooks?.beforeInvoke?.(service, key, method);
    const handlers = byName.get(service);
    assert.ok(handlers, `Missing object ${service}`);
    const fn = handlers[method];
    assert.ok(fn, `Missing handler ${service}/${method}`);
    return (await fn(makeCtx(service, key), structuredClone(input))) as T;
  }

  return { invoke, sent, tick: (ms: number) => (now += ms), now: () => now };
}

function pinalPlan(configCommit = COMMIT_A): CountyPlan {
  return {
    version: 1,
    configCommit,
    state: "AZ",
    county: "Pinal",
    scriptCounty: "pinal",
    fips: "04021",
    dataGroups: ["County", "Tax", "Sales History"],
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
  };
}

function makeCopyFetchCli(
  onFetch?: (args: string[], env?: NodeJS.ProcessEnv) => void,
): Cli {
  return async (args, _t, env) => {
    if (args[0] === "prepare" && args[1] === "fetch") {
      onFetch?.(args, env);
      await writeFile(
        args[args.indexOf("--output-zip") + 1],
        await readFile(args[args.indexOf("--input") + 1]),
      );
      return { ok: true, report: { command: "prepare", operation: "fetch" } };
    }
    throw Error("Unexpected CLI command: " + args.join(" "));
  };
}

async function setupFixture(
  t: test.TestContext,
  prefix: string,
  countyName: string,
  countyConfig: Record<string, unknown>,
  cli: Cli,
  hooks?: HarnessHooks,
) {
  const root = await mkdtemp(join(tmpdir(), prefix));
  t.after(() => rm(root, { recursive: true, force: true }));
  await mkdir(join(root, "progress", "owners"), { recursive: true });
  await writeFile(
    join(root, "progress", "owners", countyName + ".json"),
    JSON.stringify({ nodeId: "studio", generation: 1 }),
  );
  const cfg = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root },
      counties: {
        [countyName]: { enabled: true, owner: "studio", ...countyConfig },
      },
    }),
  );
  const c = cfg.counties[countyName] as SharedInputCountyConfig;
  const runtime = services(cfg, "http://127.0.0.1:1", async () => cfg, {
    root,
    resolve: async () => ({ cli, version: "2.11.0-local" }),
    gate: openGate,
  });
  t.after(() => runtime.close());
  const h = createRuntimeHarness(runtime.definitions as ServiceDef[], hooks);
  const advance = (sourceId: string, plan: CountyPlan) =>
    h.invoke("SourceWorker", `${countyName}~${sourceId}`, "advance", {
      c: { ...c, county: countyName },
      plan,
      sourceId,
    });
  return { root, cfg, c, h, advance };
}

test("one-source pass-through record becomes immediately ready before county completes and tracks three independent consumers through cleanup eligibility", async (t) => {
  const csvRoot = await mkdtemp(join(tmpdir(), "pinal-csv-"));
  t.after(() => rm(csvRoot, { recursive: true, force: true }));
  const listPath = join(csvRoot, "pinal.csv");
  await writeFile(listPath, "parcel_id\n00123-45\n00123-46\n");

  let fetches = 0;
  const { h, advance } = await setupFixture(
    t,
    "durable-handoff-",
    "pinal",
    {
      state: "AZ",
      hosts: ["assessor.pinal.example.org"],
      dataGroups: ["County", "Tax", "Sales History"],
      sources: {
        assessor: {
          list: listPath,
          batchSize: 1,
          pacing: { minGapMs: 100, concurrency: 1 },
        },
      },
    },
    makeCopyFetchCli(() => fetches++),
  );

  await advance("assessor", pinalPlan(COMMIT_A));
  assert.equal(fetches, 1);

  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
  const dsStatus = await h.invoke<DatasetTrackerStatus>(
    "DatasetTracker",
    dsKey,
    "status",
  );
  assert.equal(dsStatus.meta.configCommit, COMMIT_A);
  assert.equal(dsStatus.meta.county.fips, "04021");
  assert.equal(dsStatus.meta.county.county, "Pinal");
  assert.equal(dsStatus.counts.readyRecords, 1);
  assert.equal(dsStatus.counts.transforms.county.ready, 1);
  assert.equal(dsStatus.counts.transforms.tax.ready, 1);
  assert.equal(dsStatus.counts.transforms.sales_history.ready, 1);

  const work = await h.invoke<TransformWorkPage>(
    "DatasetTracker",
    dsKey,
    "listTransformWork",
    { transformId: "county", statuses: ["ready"], limit: 10 },
  );
  assert.equal(work.items.length, 1);
  const archiveId = work.items[0].archiveId;

  const archive = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    archiveId,
    "status",
  );
  assert.equal(
    archiveId,
    sourceArchiveKey({
      fips: "04021",
      configCommit: COMMIT_A,
      sourceId: "assessor",
      runId: archive.runId,
      recordIndex: 1,
    }),
  );
  assert.equal(archive.kind, "source");
  assert.equal(archive.configCommit, COMMIT_A);
  assert.equal(archive.sourceId, "assessor");
  assert.equal(archive.recordIndex, 1);
  assert.equal(
    (JSON.parse(archive.row!) as { parcel_id: string }).parcel_id,
    "00123-45",
  );
  assert.equal(archive.archive.kind, "local");
  assert.ok(archive.archive.location.endsWith("/prepared/0001.zip"));
  assert.equal(archive.cleanupEligible, false);
  assert.equal(archive.retainedBy.length, 3);

  // Independent consumers: county completes, tax fails, sales_history completes.
  await h.invoke("DatasetTracker", dsKey, "startTransform", {
    archiveId,
    transformId: "county",
  });
  await h.invoke("DatasetTracker", dsKey, "completeTransform", {
    archiveId,
    transformId: "county",
  });
  await h.invoke("DatasetTracker", dsKey, "startTransform", {
    archiveId,
    transformId: "tax",
  });
  await h.invoke("DatasetTracker", dsKey, "failTransform", {
    archiveId,
    transformId: "tax",
    error: "transient schema mismatch",
  });
  await h.invoke("DatasetTracker", dsKey, "startTransform", {
    archiveId,
    transformId: "sales_history",
  });
  await h.invoke("DatasetTracker", dsKey, "completeTransform", {
    archiveId,
    transformId: "sales_history",
  });

  const mid = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    archiveId,
    "status",
  );
  assert.equal(mid.cleanupEligible, false);
  assert.deepEqual(mid.retainedBy, [
    transformConsumerId("parcel_detail", "tax"),
  ]);
  assert.equal(
    mid.consumers[transformConsumerId("parcel_detail", "tax")].lastError,
    "transient schema mismatch",
  );

  // Query failed work, retry, and complete tax -> now cleanup eligible.
  const failedTax = await h.invoke<TransformWorkPage>(
    "DatasetTracker",
    dsKey,
    "listTransformWork",
    { transformId: "tax", statuses: ["failed"], limit: 10 },
  );
  assert.deepEqual(
    failedTax.items.map((i) => i.archiveId),
    [archiveId],
  );
  await h.invoke("DatasetTracker", dsKey, "retryTransform", {
    archiveId,
    transformId: "tax",
  });
  await h.invoke("DatasetTracker", dsKey, "startTransform", {
    archiveId,
    transformId: "tax",
  });
  await h.invoke("DatasetTracker", dsKey, "completeTransform", {
    archiveId,
    transformId: "tax",
  });

  const done = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    archiveId,
    "status",
  );
  assert.equal(done.cleanupEligible, true);
  assert.deepEqual(done.retainedBy, []);
  assert.equal(
    done.consumers[transformConsumerId("parcel_detail", "tax")].attempts,
    2,
  );
  assert.equal(
    JSON.parse(await readFile(done.archive.location, "utf8")).parcel_id,
    "00123-45",
  );
});

test("recovers from crash after completion receipt, partial handoff notification failure, and duplicate replay without refetching or losing consumer progress", async (t) => {
  const csvRoot = await mkdtemp(join(tmpdir(), "crash-csv-"));
  t.after(() => rm(csvRoot, { recursive: true, force: true }));
  const listPath = join(csvRoot, "pinal-one.csv");
  await writeFile(listPath, "parcel_id\n00999-01\n");

  let fetches = 0;
  let crashAfterPrepareOnce = true;
  let failDatasetNotifyOnce = true;
  const plan = pinalPlan(COMMIT_A);
  const { h, advance } = await setupFixture(
    t,
    "durable-crash-",
    "pinal",
    {
      state: "AZ",
      hosts: ["assessor.pinal.example.org"],
      dataGroups: ["County", "Tax", "Sales History"],
      sources: {
        assessor: {
          list: listPath,
          batchSize: 1,
          pacing: { minGapMs: 100, concurrency: 1 },
        },
      },
    },
    makeCopyFetchCli(() => fetches++),
    {
      afterRun: (service, _key, name) => {
        if (
          service === "SourceWorker" &&
          name === "prepare" &&
          crashAfterPrepareOnce
        ) {
          crashAfterPrepareOnce = false;
          throw Error("simulated crash after receipt before journaling");
        }
      },
      beforeInvoke: (service, _key, method) => {
        if (
          service === "DatasetTracker" &&
          method === "recordPassThrough" &&
          failDatasetNotifyOnce
        ) {
          failDatasetNotifyOnce = false;
          throw Error("transient notification failure before journaling");
        }
      },
    },
  );

  // 1. Crash after staging + writing completion receipt, before ctx.run journals.
  await assert.rejects(
    () => advance("assessor", plan),
    /simulated crash after receipt/,
  );
  assert.equal(fetches, 1);
  assert.equal(h.sent.length, 0);

  // 2. Retry hits partial notification failure after InputArchive.register succeeded.
  await assert.rejects(
    () => advance("assessor", plan),
    /transient notification failure/,
  );
  assert.equal(fetches, 1);
  assert.equal(h.sent.length, 0);

  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
  assert.equal(await h.invoke("DatasetTracker", dsKey, "status"), null);

  // 3. Replay completes handoff without refetching or inflating prepared count.
  await advance("assessor", plan);
  assert.equal(fetches, 1);
  const workerStatus = await h.invoke<{ prepared?: number; expected?: number }>(
    "SourceWorker",
    "pinal~assessor",
    "status",
  );
  assert.equal(workerStatus.prepared, 1);
  assert.equal(workerStatus.expected, 1);

  const ds = await h.invoke<DatasetTrackerStatus>(
    "DatasetTracker",
    dsKey,
    "status",
  );
  assert.equal(ds.counts.readyRecords, 1);
  const { items } = await h.invoke<TransformWorkPage>(
    "DatasetTracker",
    dsKey,
    "listTransformWork",
    { transformId: "county" },
  );
  const archiveId = items[0].archiveId;

  // Progress consumers, then replay duplicate register + recordPassThrough.
  await h.invoke("DatasetTracker", dsKey, "completeTransform", {
    archiveId,
    transformId: "county",
  });
  await h.invoke("DatasetTracker", dsKey, "failTransform", {
    archiveId,
    transformId: "tax",
    error: "bad pdf",
  });

  const before = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    archiveId,
    "status",
  );
  const dupReg = await h.invoke<{
    created: boolean;
    status: InputArchiveStatus;
  }>("InputArchive", archiveId, "register", {
    kind: "source",
    configCommit: COMMIT_A,
    county: before.county,
    sourceId: "assessor",
    runId: before.runId,
    recordIndex: 1,
    recordKey: "1",
    row: before.row,
    archive: before.archive,
    consumers: [
      {
        kind: "transform",
        datasetId: "parcel_detail",
        transformId: "county",
        publicationGroup: "County",
      },
      {
        kind: "transform",
        datasetId: "parcel_detail",
        transformId: "tax",
        publicationGroup: "Tax",
      },
      {
        kind: "transform",
        datasetId: "parcel_detail",
        transformId: "sales_history",
        publicationGroup: "Sales History",
      },
    ],
  });
  assert.equal(dupReg.created, false);
  assert.equal(
    dupReg.status.consumers[transformConsumerId("parcel_detail", "county")]
      .status,
    "completed",
  );
  assert.equal(
    dupReg.status.consumers[transformConsumerId("parcel_detail", "tax")]
      .lastError,
    "bad pdf",
  );

  const dupPass = await h.invoke<{ created: boolean; readyRecords: number }>(
    "DatasetTracker",
    dsKey,
    "recordPassThrough",
    { meta: ds.meta, archiveId },
  );
  assert.equal(dupPass.created, false);
  assert.equal(dupPass.readyRecords, 1);

  const dsAfter = await h.invoke<DatasetTrackerStatus>(
    "DatasetTracker",
    dsKey,
    "status",
  );
  assert.deepEqual(dsAfter.counts.transforms.county, {
    ready: 0,
    running: 0,
    failed: 0,
    completed: 1,
  });
  assert.deepEqual(dsAfter.counts.transforms.tax, {
    ready: 0,
    running: 0,
    failed: 1,
    completed: 0,
  });
});

test("standalone permit feeds with identical local record ID and run stay distinct when destined to the same publisher", async (t) => {
  const sameRow = JSON.stringify({
    request_identifier: "00042",
    permit_number: "00042",
  });
  const cli: Cli = async (args) => {
    if (args[0] === "prepare" && args[1] === "list") {
      await writeFile(args[args.indexOf("--output-jsonl") + 1], sameRow + "\n");
      return {
        ok: true,
        report: { count: 1, portal_total: 1, listed_count: 1 },
      };
    }
    if (args[0] === "prepare" && args[1] === "fetch") {
      const source = args[args.indexOf("--source") + 1];
      await writeFile(
        args[args.indexOf("--output-zip") + 1],
        JSON.stringify({ source, id: "00042" }),
      );
      return { ok: true, report: { command: "prepare", operation: "fetch" } };
    }
    throw Error("Unexpected CLI command: " + args.join(" "));
  };
  const plan: CountyPlan = {
    version: 1,
    configCommit: COMMIT_A,
    state: "CA",
    county: "Sacramento",
    scriptCounty: "sacramento",
    fips: "06067",
    dataGroups: ["Property Improvement"],
    sources: {
      permits_services1: { mode: "list", host: "services1.arcgis.example.org" },
      permits_services5: { mode: "list", host: "services5.arcgis.example.org" },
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

  const { h, advance } = await setupFixture(
    t,
    "durable-permits-",
    "sacramento",
    {
      state: "CA",
      hosts: ["services1.arcgis.example.org", "services5.arcgis.example.org"],
      dataGroups: ["Property Improvement"],
      sources: {
        permits_services1: {
          hosts: ["services1.arcgis.example.org"],
          backfill: { startFrom: "2026-12-01", through: "2026-12-01" },
          pacing: { minGapMs: 100, concurrency: 1 },
        },
        permits_services5: {
          hosts: ["services5.arcgis.example.org"],
          backfill: { startFrom: "2026-12-01", through: "2026-12-01" },
          pacing: { minGapMs: 100, concurrency: 1 },
        },
      },
    },
    cli,
  );

  await advance("permits_services1", plan);
  await advance("permits_services5", plan);

  const ds1Key = datasetTrackerKey("06067", "permits_s1", COMMIT_A);
  const ds5Key = datasetTrackerKey("06067", "permits_s5", COMMIT_A);
  const w1 = await h.invoke<TransformWorkPage>(
    "DatasetTracker",
    ds1Key,
    "listTransformWork",
    { transformId: "permits_s1" },
  );
  const w5 = await h.invoke<TransformWorkPage>(
    "DatasetTracker",
    ds5Key,
    "listTransformWork",
    { transformId: "permits_s5" },
  );
  assert.notEqual(w1.items[0].archiveId, w5.items[0].archiveId);

  const a1 = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    w1.items[0].archiveId,
    "status",
  );
  const a5 = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    w5.items[0].archiveId,
    "status",
  );
  assert.equal(a1.runId, a5.runId);
  assert.equal(a1.recordIndex, a5.recordIndex);
  assert.equal(a1.row, sameRow);
  assert.equal(a5.row, sameRow);
  const c1 = a1.consumers[transformConsumerId("permits_s1", "permits_s1")];
  const c5 = a5.consumers[transformConsumerId("permits_s5", "permits_s5")];
  assert.equal(c1.kind, "transform");
  assert.equal(c5.kind, "transform");
  assert.equal(c1.publicationGroup, "Property Improvement");
  assert.equal(c5.publicationGroup, "Property Improvement");
  assert.notEqual(c1.workId, c5.workId);

  await h.invoke("DatasetTracker", ds1Key, "completeTransform", {
    archiveId: a1.archiveId,
    transformId: "permits_s1",
  });
  assert.equal(
    (await h.invoke<InputArchiveStatus>("InputArchive", a1.archiveId, "status"))
      .cleanupEligible,
    true,
  );
  assert.equal(
    (await h.invoke<InputArchiveStatus>("InputArchive", a5.archiveId, "status"))
      .cleanupEligible,
    false,
  );
});

test("assembled datasets track multi-source prerequisites in either order, share inputs with pass-through, register assembled records idempotently, and retain evidence until assembly and all transforms finish", async (t) => {
  async function runScenario(
    order: "assessor-first" | "permits-first",
    commit: string,
  ) {
    const csvRoot = await mkdtemp(join(tmpdir(), "hills-csv-"));
    t.after(() => rm(csvRoot, { recursive: true, force: true }));
    const assessorCsv = join(csvRoot, "assessor.csv");
    const permitsCsv = join(csvRoot, "permits.csv");
    await writeFile(assessorCsv, "parcel_id\n00123-45\n00123-46\n");
    await writeFile(permitsCsv, "parcel_id\n00123-46\n00123-45\n");

    const plan: CountyPlan = {
      version: 1,
      configCommit: commit,
      state: "FL",
      county: "Hillsborough",
      scriptCounty: "hillsborough",
      fips: "12057",
      dataGroups: ["County", "Tax", "Sales History"],
      sources: {
        assessor: { mode: "direct", host: "assessor.hillsborough.example.org" },
        permits: { mode: "direct", host: "permits.hillsborough.example.org" },
      },
      datasets: {
        parcel_detail: { sources: ["assessor"] },
        parcel_enriched: {
          sources: ["assessor", "permits"],
          assemble: "by_parcel",
        },
      },
      transforms: {
        county: { dataset: "parcel_detail" },
        enriched_tax: { dataset: "parcel_enriched" },
        enriched_sales: { dataset: "parcel_enriched" },
      },
      publications: {
        County: ["county"],
        Tax: ["enriched_tax"],
        "Sales History": ["enriched_sales"],
      },
    };
    const { root, h, advance } = await setupFixture(
      t,
      "durable-assemble-",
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
            hosts: ["assessor.hillsborough.example.org"],
            list: assessorCsv,
            batchSize: 1,
            pacing: { minGapMs: 100, concurrency: 1 },
          },
          permits: {
            hosts: ["permits.hillsborough.example.org"],
            list: permitsCsv,
            batchSize: 1,
            pacing: { minGapMs: 100, concurrency: 1 },
          },
        },
      },
      makeCopyFetchCli(),
    );

    const passKey = datasetTrackerKey("12057", "parcel_detail", commit);
    const asmKey = datasetTrackerKey("12057", "parcel_enriched", commit);

    if (order === "assessor-first") {
      await advance("assessor", plan);
      const pass1 = await h.invoke<DatasetTrackerStatus>(
        "DatasetTracker",
        passKey,
        "status",
      );
      assert.equal(pass1.counts.readyRecords, 1);
      const asm1 = await h.invoke<DatasetTrackerStatus>(
        "DatasetTracker",
        asmKey,
        "status",
      );
      assert.equal(asm1.assemblyReady, false);
      assert.equal(asm1.assembly?.status, "waiting");
      assert.equal(asm1.counts.readyRecords, 0);
      assert.deepEqual(asm1.missingSources, ["assessor", "permits"]);

      const passWork = await h.invoke<TransformWorkPage>(
        "DatasetTracker",
        passKey,
        "listTransformWork",
        { transformId: "county" },
      );
      await h.invoke("DatasetTracker", passKey, "completeTransform", {
        archiveId: passWork.items[0].archiveId,
        transformId: "county",
      });
      const sharedRec1 = await h.invoke<InputArchiveStatus>(
        "InputArchive",
        passWork.items[0].archiveId,
        "status",
      );
      assert.equal(sharedRec1.cleanupEligible, false);
      assert.deepEqual(sharedRec1.retainedBy, [
        assembleConsumerId("parcel_enriched"),
      ]);

      await advance("assessor", plan);
      assert.deepEqual(
        (
          await h.invoke<DatasetTrackerStatus>(
            "DatasetTracker",
            asmKey,
            "status",
          )
        ).missingSources,
        ["permits"],
      );
      await advance("permits", plan);
      assert.equal(
        (
          await h.invoke<DatasetTrackerStatus>(
            "DatasetTracker",
            asmKey,
            "status",
          )
        ).assemblyReady,
        false,
      );
      await advance("permits", plan);
    } else {
      await advance("permits", plan);
      await advance("permits", plan);
      assert.deepEqual(
        (
          await h.invoke<DatasetTrackerStatus>(
            "DatasetTracker",
            asmKey,
            "status",
          )
        ).missingSources,
        ["assessor"],
      );
      await advance("assessor", plan);
      await advance("assessor", plan);
    }

    const asmReady = await h.invoke<DatasetTrackerStatus>(
      "DatasetTracker",
      asmKey,
      "status",
    );
    assert.equal(asmReady.assemblyReady, true);
    assert.equal(asmReady.assembly?.status, "ready");
    assert.deepEqual(asmReady.missingSources, []);
    assert.equal(asmReady.sources?.assessor.recordCount, 2);
    assert.equal(asmReady.sources?.permits.recordCount, 2);

    const assessorPage1 = await h.invoke<SourceInputPage>(
      "DatasetTracker",
      asmKey,
      "listSourceInputs",
      { sourceId: "assessor", offset: 0, limit: 1 },
    );
    assert.equal(assessorPage1.archiveIds.length, 1);
    assert.equal(assessorPage1.nextOffset, 1);
    assert.equal(assessorPage1.sourceComplete, true);

    if (order === "assessor-first") {
      // Failed assembly retains upstream source archives and blocks acknowledgement.
      await h.invoke("DatasetTracker", asmKey, "startAssembly");
      await h.invoke("DatasetTracker", asmKey, "failAssembly", {
        error: "assembler crashed",
      });
      await assert.rejects(
        () =>
          h.invoke("DatasetTracker", asmKey, "acknowledgeSourceInputs", {
            sourceId: "assessor",
            offset: 0,
            limit: 10,
          }),
        /assembly.*completed/i,
      );

      // Retry assembly and register assembled record idempotently (preserving string recordKey).
      await h.invoke("DatasetTracker", asmKey, "startAssembly");
      const regInput = {
        runId: "asm-run-1",
        recordKey: "00123-45",
        archive: { kind: "local" as const, location: join(root, "asm-1.zip") },
      };
      const reg1 = await h.invoke<{
        archiveId: string;
        created: boolean;
        recordKey: string;
      }>("DatasetTracker", asmKey, "registerAssembledRecord", regInput);
      const regDup = await h.invoke<{ archiveId: string; created: boolean }>(
        "DatasetTracker",
        asmKey,
        "registerAssembledRecord",
        regInput,
      );
      assert.equal(reg1.created, true);
      assert.equal(regDup.created, false);
      assert.equal(reg1.recordKey, "00123-45");
      assert.equal(
        reg1.archiveId,
        assembledArchiveKey({
          fips: "12057",
          configCommit: commit,
          datasetId: "parcel_enriched",
          runId: "asm-run-1",
          recordKey: "00123-45",
        }),
      );

      const asmArc = await h.invoke<InputArchiveStatus>(
        "InputArchive",
        reg1.archiveId,
        "status",
      );
      assert.equal(asmArc.kind, "assembled");
      assert.equal(asmArc.recordKey, "00123-45");
      assert.equal(asmArc.cleanupEligible, false);
      assert.equal(Object.keys(asmArc.consumers).length, 2);

      // Complete assembly and acknowledge assessor source inputs in bounded pages of 1.
      await h.invoke("DatasetTracker", asmKey, "completeAssembly");
      assert.deepEqual(
        await h.invoke("DatasetTracker", asmKey, "acknowledgeSourceInputs", {
          sourceId: "assessor",
          offset: 0,
          limit: 1,
        }),
        { acknowledged: 1, nextOffset: 1, done: false },
      );
      assert.equal(
        (
          await h.invoke<InputArchiveStatus>(
            "InputArchive",
            assessorPage1.archiveIds[0],
            "status",
          )
        ).cleanupEligible,
        true,
      );

      assert.deepEqual(
        await h.invoke("DatasetTracker", asmKey, "acknowledgeSourceInputs", {
          sourceId: "assessor",
          offset: 1,
          limit: 1,
        }),
        { acknowledged: 1, nextOffset: null, done: true },
      );
      const assessorPage2 = await h.invoke<SourceInputPage>(
        "DatasetTracker",
        asmKey,
        "listSourceInputs",
        { sourceId: "assessor", offset: 1, limit: 1 },
      );
      const rec2After = await h.invoke<InputArchiveStatus>(
        "InputArchive",
        assessorPage2.archiveIds[0],
        "status",
      );
      assert.equal(rec2After.cleanupEligible, false);
      assert.deepEqual(rec2After.retainedBy, [
        transformConsumerId("parcel_detail", "county"),
      ]);
    }
  }

  await runScenario("assessor-first", COMMIT_A);
  await runScenario("permits-first", COMMIT_B);
});

test("single-source bulk dataset with explicit assembler waits for bulk input instead of pass-through", async (t) => {
  const plan: CountyPlan = {
    version: 1,
    configCommit: COMMIT_A,
    state: "OH",
    county: "Franklin",
    scriptCounty: "franklin",
    fips: "39049",
    dataGroups: ["County"],
    sources: { bulk_roll: { mode: "bulk", host: "ftp.franklin.example.org" } },
    datasets: {
      roll_records: { sources: ["bulk_roll"], assemble: "split_roll" },
    },
    transforms: { county: { dataset: "roll_records" } },
    publications: { County: ["county"] },
  };
  const { h, advance } = await setupFixture(
    t,
    "durable-bulk-asm-",
    "franklin",
    {
      state: "OH",
      hosts: ["ftp.franklin.example.org"],
      dataGroups: ["County"],
      sources: { bulk_roll: { pacing: { minGapMs: 100, concurrency: 1 } } },
    },
    makeCopyFetchCli(),
  );

  await advance("bulk_roll", plan);
  const ds = await h.invoke<DatasetTrackerStatus>(
    "DatasetTracker",
    datasetTrackerKey("39049", "roll_records", COMMIT_A),
    "status",
  );
  assert.equal(ds.counts.readyRecords, 0);
  assert.equal(ds.assemblyReady, true);
  assert.equal(ds.sources?.bulk_roll.recordCount, 1);
  assert.equal(ds.sources?.bulk_roll.sourceComplete, true);
});

test("enforces strict 40-char revision separation across shared 12-char prefixes and rejects malformed or premature state transitions", async (t) => {
  const SHARED_A = "abcdef012345" + "1".repeat(28);
  const SHARED_B = "abcdef012345" + "2".repeat(28);

  assert.throws(
    () => datasetTrackerKey("04021", "parcel_detail", "abcdef012345"),
    /Invalid pinned config commit/,
  );
  assert.throws(
    () =>
      sourceArchiveKey({
        fips: "04021",
        configCommit: "abcdef012345",
        sourceId: "assessor",
        runId: "list-1",
        recordIndex: 1,
      }),
    /Invalid pinned config commit/,
  );
  assert.throws(
    () =>
      assembledArchiveKey({
        fips: "04021",
        configCommit: "abcdef012345",
        datasetId: "parcel_enriched",
        runId: "asm-1",
        recordKey: "00123-45",
      }),
    /Invalid pinned config commit/,
  );

  const csvRoot = await mkdtemp(join(tmpdir(), "rev-csv-"));
  t.after(() => rm(csvRoot, { recursive: true, force: true }));
  const listPath = join(csvRoot, "pinal.csv");
  await writeFile(listPath, "parcel_id\n00123-45\n");

  const { h, advance } = await setupFixture(
    t,
    "durable-rev-",
    "pinal",
    {
      state: "AZ",
      hosts: ["assessor.pinal.example.org"],
      dataGroups: ["County", "Tax", "Sales History"],
      sources: {
        assessor: { list: listPath, pacing: { minGapMs: 100, concurrency: 1 } },
      },
    },
    makeCopyFetchCli(),
  );

  await advance("assessor", pinalPlan(SHARED_A));
  await advance("assessor", pinalPlan(SHARED_B));

  const dsAKey = datasetTrackerKey("04021", "parcel_detail", SHARED_A);
  const dsBKey = datasetTrackerKey("04021", "parcel_detail", SHARED_B);
  const arcA = (
    await h.invoke<TransformWorkPage>(
      "DatasetTracker",
      dsAKey,
      "listTransformWork",
      { transformId: "county" },
    )
  ).items[0].archiveId;
  const arcB = (
    await h.invoke<TransformWorkPage>(
      "DatasetTracker",
      dsBKey,
      "listTransformWork",
      { transformId: "county" },
    )
  ).items[0].archiveId;
  assert.notEqual(arcA, arcB);

  for (const transformId of ["county", "tax", "sales_history"]) {
    await h.invoke("DatasetTracker", dsAKey, "completeTransform", {
      archiveId: arcA,
      transformId,
    });
  }
  const statusA = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    arcA,
    "status",
  );
  const statusB = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    arcB,
    "status",
  );
  assert.equal(statusA.configCommit, SHARED_A);
  assert.equal(statusB.configCommit, SHARED_B);
  assert.equal(statusA.cleanupEligible, true);
  assert.equal(statusB.cleanupEligible, false);

  await assert.rejects(
    () =>
      h.invoke("DatasetTracker", dsAKey, "failTransform", {
        archiveId: arcA,
        transformId: "county",
        error: "late failure",
      }),
    /Completed consumer.*cannot transition/,
  );

  await assert.rejects(
    () =>
      h.invoke("InputArchive", arcA, "register", {
        kind: "source",
        configCommit: SHARED_A,
        county: statusA.county,
        sourceId: "assessor",
        runId: statusA.runId,
        recordIndex: 1,
        recordKey: "1",
        row: statusA.row,
        archive: { kind: "local", location: "/different/path.zip" },
        consumers: [
          {
            kind: "transform",
            datasetId: "parcel_detail",
            transformId: "county",
            publicationGroup: "County",
          },
        ],
      }),
    /Conflicting re-registration/,
  );
});

const restateBinary = process.env.RESTATE_SERVER;
test(
  "end-to-end real Restate durable handoff for shared pass-through, distinct permit feeds, and multi-source assembly",
  { skip: !restateBinary, timeout: 90000 },
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), "restate-durable-"));
    const port = randomInt(25000, 45000);
    const ingress = "http://127.0.0.1:" + port;
    const admin = "http://127.0.0.1:" + (port + 1);
    const toml = (await readFile("deploy/restate.toml", "utf8"))
      .replace("15122", String(port + 2))
      .replace("18080", String(port))
      .replace("19070", String(port + 1));
    await writeFile(join(root, "server.toml"), toml);
    const server = spawn(
      restateBinary!,
      ["-c", "server.toml", "--no-logo", "--log-filter", "error"],
      { cwd: root, stdio: "inherit" },
    );

    const driverService = r.service({
      name: "TestDatasetDriver",
      handlers: {
        call: async (
          ctx: r.Context,
          {
            key,
            method,
            input,
          }: { key: string; method: string; input?: unknown },
        ) => {
          const client = ctx.objectClient(datasetTracker, key) as Record<
            string,
            (arg?: unknown) => Promise<unknown>
          >;
          return client[method](input);
        },
      },
    });
    const driverServer = createServer(
      r.createEndpointHandler({ services: [driverService] }),
    );
    const driverSessions = new Set<ServerHttp2Session>();
    driverServer.on("session", (s) => {
      driverSessions.add(s);
      s.on("close", () => driverSessions.delete(s));
    });
    driverServer.listen(port + 4, "127.0.0.1");
    await once(driverServer, "listening");

    let app: Awaited<ReturnType<typeof start>> | undefined;
    t.after(async () => {
      await app?.close();
      driverServer.close();
      for (const s of driverSessions) s.destroy();
      if (server.exitCode === null) {
        const exit = once(server, "exit");
        server.kill();
        await exit;
      }
      await rm(root, { recursive: true, force: true });
    });

    for (let i = 0; i < 150; i++) {
      if (
        await fetch(admin + "/health")
          .then((res) => res.ok)
          .catch(() => false)
      )
        break;
      await wait(100);
    }

    const regDriver = await fetch(admin + "/deployments", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ uri: `http://127.0.0.1:${port + 4}/` }),
    });
    assert.ok(regDriver.ok, "Failed to register test driver service");

    const pinalCsv = join(root, "pinal.csv");
    const hillsAssessorCsv = join(root, "hills-assessor.csv");
    const hillsPermitsCsv = join(root, "hills-permits.csv");
    await writeFile(pinalCsv, "parcel_id\n00101-A\n");
    await writeFile(hillsAssessorCsv, "parcel_id\n00501\n");
    await writeFile(hillsPermitsCsv, "parcel_id\n00501\n");

    const fakeCliPath = join(root, "fake-cli.mjs");
    await writeFile(
      fakeCliPath,
      `#!/usr/bin/env node
import { readFileSync, writeFileSync } from "node:fs";
const args = process.argv.slice(2);
if (args[0] === "--version") {
  process.stdout.write("elephant-cli 2.11.0\\n");
  process.exit(0);
}
const flag = (k) => args[args.indexOf(k) + 1];
if (args[1] === "prepare" && args[2] === "--plan") {
  const county = flag("--county");
  if (county === "pinal") {
    process.stdout.write(JSON.stringify({
      command: "prepare",
      operation: "plan",
      input: { state: "AZ", county: "Pinal", data_groups: ["County", "Tax", "Sales History"] },
      version: 1,
      config_commit: ${JSON.stringify(COMMIT_A)},
      sources: { assessor: { mode: "direct", host: "assessor.pinal.example.org" } },
      datasets: { parcel_detail: { sources: ["assessor"] } },
      transforms: {
        county: { dataset: "parcel_detail" },
        tax: { dataset: "parcel_detail" },
        sales_history: { dataset: "parcel_detail" },
      },
      publications: { County: ["county"], Tax: ["tax"], "Sales History": ["sales_history"] },
    }));
    process.exit(0);
  }
  if (county === "sacramento") {
    process.stdout.write(JSON.stringify({
      command: "prepare",
      operation: "plan",
      input: { state: "CA", county: "Sacramento", data_groups: ["Property Improvement"] },
      version: 1,
      config_commit: ${JSON.stringify(COMMIT_B)},
      sources: {
        permits_services1: { mode: "list", host: "services1.arcgis.example.org" },
        permits_services5: { mode: "list", host: "services5.arcgis.example.org" },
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
    }));
    process.exit(0);
  }
  if (county === "hillsborough") {
    process.stdout.write(JSON.stringify({
      command: "prepare",
      operation: "plan",
      input: { state: "FL", county: "Hillsborough", data_groups: ["County", "Tax"] },
      version: 1,
      config_commit: ${JSON.stringify(COMMIT_C)},
      sources: {
        assessor: { mode: "direct", host: "assessor.hillsborough.example.org" },
        permits: { mode: "direct", host: "permits.hillsborough.example.org" },
      },
      datasets: {
        parcel_detail: { sources: ["assessor"] },
        parcel_enriched: { sources: ["assessor", "permits"], assemble: "by_parcel" },
      },
      transforms: {
        county: { dataset: "parcel_detail" },
        enriched_tax: { dataset: "parcel_enriched" },
      },
      publications: { County: ["county"], Tax: ["enriched_tax"] },
    }));
    process.exit(0);
  }
}
if (args[1] === "prepare" && args[2] === "list") {
  writeFileSync(flag("--output-jsonl"), JSON.stringify({ request_identifier: "00042" }) + "\\n");
  process.stdout.write(JSON.stringify({ command: "prepare", operation: "list", count: 1, portal_total: 1, listed_count: 1 }));
  process.exit(0);
}
if (args[1] === "prepare" && args[2] === "fetch") {
  writeFileSync(flag("--output-zip"), readFileSync(flag("--input")));
  process.stdout.write(JSON.stringify({ command: "prepare", operation: "fetch" }));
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
            state: "AZ",
            hosts: ["assessor.pinal.example.org"],
            dataGroups: ["County", "Tax", "Sales History"],
            sources: {
              assessor: {
                list: pinalCsv,
                pacing: { minGapMs: 100, concurrency: 1 },
              },
            },
          },
          sacramento: {
            enabled: true,
            owner: "testnode",
            state: "CA",
            hosts: [
              "services1.arcgis.example.org",
              "services5.arcgis.example.org",
            ],
            dataGroups: ["Property Improvement"],
            sources: {
              permits_services1: {
                hosts: ["services1.arcgis.example.org"],
                backfill: { startFrom: "2026-12-01", through: "2026-12-01" },
                pacing: { minGapMs: 100, concurrency: 1 },
              },
              permits_services5: {
                hosts: ["services5.arcgis.example.org"],
                backfill: { startFrom: "2026-12-01", through: "2026-12-01" },
                pacing: { minGapMs: 100, concurrency: 1 },
              },
            },
          },
          hillsborough: {
            enabled: true,
            owner: "testnode",
            state: "FL",
            hosts: [
              "assessor.hillsborough.example.org",
              "permits.hillsborough.example.org",
            ],
            dataGroups: ["County", "Tax"],
            sources: {
              assessor: {
                hosts: ["assessor.hillsborough.example.org"],
                list: hillsAssessorCsv,
                pacing: { minGapMs: 100, concurrency: 1 },
              },
              permits: {
                hosts: ["permits.hillsborough.example.org"],
                list: hillsPermitsCsv,
                pacing: { minGapMs: 100, concurrency: 1 },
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

    const postJson = async <T>(path: string, body?: unknown): Promise<T> => {
      const res = await fetch(ingress + path, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: body === undefined ? undefined : JSON.stringify(body),
      });
      if (!res.ok)
        assert.fail(`POST ${path} failed (${res.status}): ${await res.text()}`);
      return (await res.json()) as T;
    };
    const drive = <T>(key: string, method: string, input?: unknown) =>
      postJson<T>("/TestDatasetDriver/call", { key, method, input });

    const pinalDsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
    const sac1DsKey = datasetTrackerKey("06067", "permits_s1", COMMIT_B);
    const sac5DsKey = datasetTrackerKey("06067", "permits_s5", COMMIT_B);
    const hillsPassKey = datasetTrackerKey("12057", "parcel_detail", COMMIT_C);
    const hillsAsmKey = datasetTrackerKey("12057", "parcel_enriched", COMMIT_C);

    let pinalDs: DatasetTrackerStatus | null = null;
    let sac1Ds: DatasetTrackerStatus | null = null;
    let sac5Ds: DatasetTrackerStatus | null = null;
    let hillsAsm: DatasetTrackerStatus | null = null;
    for (let i = 0; i < 150; i++) {
      [pinalDs, sac1Ds, sac5Ds, hillsAsm] = await Promise.all(
        [pinalDsKey, sac1DsKey, sac5DsKey, hillsAsmKey].map((k) =>
          fetch(`${ingress}/DatasetTracker/${k}/status`)
            .then((res) =>
              res.ok
                ? (res.json() as Promise<DatasetTrackerStatus | null>)
                : null,
            )
            .catch(() => null),
        ),
      );
      if (
        pinalDs?.counts.readyRecords === 1 &&
        sac1Ds?.counts.readyRecords === 1 &&
        sac5Ds?.counts.readyRecords === 1 &&
        hillsAsm?.assemblyReady === true
      )
        break;
      await wait(100);
    }

    // 1. AZ/Pinal: 1 shared archive, 3 independent transforms, fail/retry/complete -> cleanup eligible.
    assert.equal(pinalDs?.counts.readyRecords, 1);
    const pinalWork = await postJson<TransformWorkPage>(
      `/DatasetTracker/${pinalDsKey}/listTransformWork`,
      { transformId: "county", statuses: ["ready"] },
    );
    const pinalArcId = pinalWork.items[0].archiveId;
    await drive(pinalDsKey, "completeTransform", {
      archiveId: pinalArcId,
      transformId: "county",
    });
    await drive(pinalDsKey, "failTransform", {
      archiveId: pinalArcId,
      transformId: "tax",
      error: "transient parse error",
    });
    await drive(pinalDsKey, "completeTransform", {
      archiveId: pinalArcId,
      transformId: "sales_history",
    });
    const eligMid = (await fetch(
      `${ingress}/InputArchive/${pinalArcId}/cleanupEligibility`,
    ).then((res) => res.json())) as CleanupEligibility;
    assert.equal(eligMid.eligible, false);
    assert.deepEqual(eligMid.retainedBy, [
      transformConsumerId("parcel_detail", "tax"),
    ]);

    await postJson(`/DatasetTracker/${pinalDsKey}/retryTransform`, {
      archiveId: pinalArcId,
      transformId: "tax",
    });
    await drive(pinalDsKey, "completeTransform", {
      archiveId: pinalArcId,
      transformId: "tax",
    });
    const eligDone = (await fetch(
      `${ingress}/InputArchive/${pinalArcId}/cleanupEligibility`,
    ).then((res) => res.json())) as CleanupEligibility;
    assert.equal(eligDone.eligible, true);

    // 2. CA/Sacramento: two standalone feeds with identical local ID "00042" and run stay distinct.
    const s1Work = await postJson<TransformWorkPage>(
      `/DatasetTracker/${sac1DsKey}/listTransformWork`,
      { transformId: "permits_s1" },
    );
    const s5Work = await postJson<TransformWorkPage>(
      `/DatasetTracker/${sac5DsKey}/listTransformWork`,
      { transformId: "permits_s5" },
    );
    assert.notEqual(s1Work.items[0].archiveId, s5Work.items[0].archiveId);
    const s1Arc = (await fetch(
      `${ingress}/InputArchive/${s1Work.items[0].archiveId}/status`,
    ).then((res) => res.json())) as InputArchiveStatus;
    const s5Arc = (await fetch(
      `${ingress}/InputArchive/${s5Work.items[0].archiveId}/status`,
    ).then((res) => res.json())) as InputArchiveStatus;
    assert.equal(s1Arc.runId, s5Arc.runId);
    assert.equal(s1Arc.row, s5Arc.row);
    assert.notEqual(s1Arc.sourceId, s5Arc.sourceId);

    // 3. FL/Hillsborough: multi-source assembled dataset + shared input lifecycle.
    assert.equal(hillsAsm?.assemblyReady, true);
    const hillsInputs = await postJson<SourceInputPage>(
      `/DatasetTracker/${hillsAsmKey}/listSourceInputs`,
      { sourceId: "assessor" },
    );
    const sharedAssessorArcId = hillsInputs.archiveIds[0];
    await drive(hillsPassKey, "completeTransform", {
      archiveId: sharedAssessorArcId,
      transformId: "county",
    });
    const beforeAsmElig = (await fetch(
      `${ingress}/InputArchive/${sharedAssessorArcId}/cleanupEligibility`,
    ).then((res) => res.json())) as CleanupEligibility;
    assert.equal(beforeAsmElig.eligible, false);
    assert.deepEqual(beforeAsmElig.retainedBy, [
      assembleConsumerId("parcel_enriched"),
    ]);

    await drive(hillsAsmKey, "startAssembly");
    const regA = await drive<{ archiveId: string; created: boolean }>(
      hillsAsmKey,
      "registerAssembledRecord",
      {
        runId: "asm-1",
        recordKey: "00501",
        archive: { kind: "local", location: join(root, "asm-00501.zip") },
      },
    );
    const regADup = await drive<{ archiveId: string; created: boolean }>(
      hillsAsmKey,
      "registerAssembledRecord",
      {
        runId: "asm-1",
        recordKey: "00501",
        archive: { kind: "local", location: join(root, "asm-00501.zip") },
      },
    );
    assert.equal(regA.created, true);
    assert.equal(regADup.created, false);
    assert.equal(regA.archiveId, regADup.archiveId);

    await drive(hillsAsmKey, "completeAssembly");
    await drive(hillsAsmKey, "acknowledgeSourceInputs", {
      sourceId: "assessor",
      offset: 0,
      limit: 10,
    });
    const afterAsmElig = (await fetch(
      `${ingress}/InputArchive/${sharedAssessorArcId}/cleanupEligibility`,
    ).then((res) => res.json())) as CleanupEligibility;
    assert.equal(afterAsmElig.eligible, true);
  },
);
