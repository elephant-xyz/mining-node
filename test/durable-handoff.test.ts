import { test } from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { randomInt } from "node:crypto";
import { once } from "node:events";
import { createServer as createHttpServer } from "node:http";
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
import {
  createArtifactStore,
  sourceArtifactKey,
} from "../src/artifact-store.ts";
import { readConfig, type SharedInputCountyConfig } from "../src/config.ts";
import type { CountyPlan } from "../src/county-plan.ts";
import {
  assembleConsumerId,
  assembledArchiveKey,
  datasetTracker,
  datasetTrackerKey,
  sourceArchiveKey,
  transformConsumerId,
  type DatasetTrackerStatus,
  type InputArchiveStatus,
  type SourceInputPage,
  type TransformStatus,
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
const pacing = { minGapMs: 100, concurrency: 1 };
const openGate = () => ({
  acquire: async () => "permit",
  release: async () => {},
  challenge: async () => {},
});
const txSpec = (
  transformId: string,
  publicationGroup: string,
  datasetId = "parcel_detail",
) => ({ kind: "transform" as const, datasetId, transformId, publicationGroup });

function createRuntimeHarness(definitions: ServiceDef[], hooks?: HarnessHooks) {
  const byName = new Map(
    definitions.filter((d) => d.object).map((d) => [d.name, d.object!]),
  );
  const stores = new Map<string, Map<string, unknown>>();
  const sent: { to: string; key: string; method: string; input: unknown }[] =
    [];
  const now = Date.parse("2026-12-19T10:00:00Z");

  const makeCtx = (service: string, key: string) => {
    const id = service + "::" + key;
    const state = stores.get(id) ?? stores.set(id, new Map()).get(id)!;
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
    const fn = byName.get(service)?.[method];
    assert.ok(fn, `Missing handler ${service}/${method}`);
    return (await fn(makeCtx(service, key), structuredClone(input))) as T;
  }

  return { invoke, sent };
}

function pinalConfig(list: string, batchSize?: number) {
  return {
    state: "AZ",
    hosts: ["assessor.pinal.example.org"],
    dataGroups: ["County", "Tax", "Sales History"],
    sources: {
      assessor: { list, batchSize, pacing },
    },
  };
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

function sacramentoConfig() {
  return {
    state: "CA",
    hosts: ["services1.arcgis.example.org", "services5.arcgis.example.org"],
    dataGroups: ["Property Improvement"],
    sources: {
      permits_services1: {
        hosts: ["services1.arcgis.example.org"],
        backfill: { startFrom: "2026-12-01", through: "2026-12-01" },
        pacing,
      },
      permits_services5: {
        hosts: ["services5.arcgis.example.org"],
        backfill: { startFrom: "2026-12-01", through: "2026-12-01" },
        pacing,
      },
    },
  };
}

function sacramentoPlan(configCommit = COMMIT_A): CountyPlan {
  return {
    version: 1,
    configCommit,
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
}

function hillsboroughConfig(
  assessorList: string,
  permitsList: string,
  batchSize?: number,
) {
  return {
    state: "FL",
    hosts: [
      "assessor.hillsborough.example.org",
      "permits.hillsborough.example.org",
    ],
    dataGroups: ["County", "Tax", "Sales History"],
    sources: {
      assessor: {
        hosts: ["assessor.hillsborough.example.org"],
        list: assessorList,
        batchSize,
        pacing,
      },
      permits: {
        hosts: ["permits.hillsborough.example.org"],
        list: permitsList,
        batchSize,
        pacing,
      },
    },
  };
}

function hillsboroughPlan(configCommit = COMMIT_A): CountyPlan {
  return {
    version: 1,
    configCommit,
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
}

function toCliPlanReport(plan: CountyPlan) {
  return {
    command: "prepare",
    operation: "plan",
    input: {
      state: plan.state,
      county: plan.county,
      data_groups: plan.dataGroups,
    },
    version: plan.version,
    config_commit: plan.configCommit,
    sources: plan.sources,
    datasets: plan.datasets,
    transforms: plan.transforms,
    publications: plan.publications,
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
  const dsStatus = (key: string) =>
    h.invoke<DatasetTrackerStatus>("DatasetTracker", key, "status");
  const archive = (id: string) =>
    h.invoke<InputArchiveStatus>("InputArchive", id, "status");
  const work = (
    key: string,
    transformId: string,
    statuses?: TransformStatus[],
  ) =>
    h.invoke<TransformWorkPage>("DatasetTracker", key, "listTransformWork", {
      transformId,
      statuses,
    });
  const setTx = (
    key: string,
    archiveId: string,
    transformId: string,
    status: TransformStatus,
    error?: string,
  ) =>
    h.invoke("DatasetTracker", key, "setTransformStatus", {
      archiveId,
      transformId,
      status,
      error,
    });
  return { root, h, advance, dsStatus, archive, work, setTx };
}

test("one-source pass-through record becomes immediately ready before county completes and tracks three independent consumers through cleanup eligibility", async (t) => {
  const csvRoot = await mkdtemp(join(tmpdir(), "pinal-csv-"));
  t.after(() => rm(csvRoot, { recursive: true, force: true }));
  const listPath = join(csvRoot, "pinal.csv");
  await writeFile(listPath, "parcel_id\n00123-45\n00123-46\n");

  let fetches = 0;
  const { root, advance, dsStatus, archive, work, setTx } = await setupFixture(
    t,
    "durable-handoff-",
    "pinal",
    pinalConfig(listPath, 1),
    makeCopyFetchCli(() => fetches++),
  );

  await advance("assessor", pinalPlan(COMMIT_A));
  assert.equal(fetches, 1);

  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
  const ds = await dsStatus(dsKey);
  assert.equal(ds.meta.configCommit, COMMIT_A);
  assert.equal(ds.meta.county.fips, "04021");
  assert.equal(ds.meta.county.county, "Pinal");
  assert.equal(ds.counts.readyRecords, 1);
  assert.equal(ds.counts.transforms.county.ready, 1);
  assert.equal(ds.counts.transforms.tax.ready, 1);
  assert.equal(ds.counts.transforms.sales_history.ready, 1);

  const readyWork = await work(dsKey, "county", ["ready"]);
  assert.equal(readyWork.items.length, 1);
  const archiveId = readyWork.items[0].archiveId;

  const arc = await archive(archiveId);
  assert.equal(
    archiveId,
    sourceArchiveKey({
      fips: "04021",
      configCommit: COMMIT_A,
      sourceId: "assessor",
      runId: arc.runId,
      recordIndex: 1,
    }),
  );
  assert.equal(arc.kind, "source");
  assert.equal(arc.configCommit, COMMIT_A);
  assert.equal(arc.sourceId, "assessor");
  assert.equal(arc.recordIndex, 1);
  assert.equal(
    (JSON.parse(arc.row!) as { parcel_id: string }).parcel_id,
    "00123-45",
  );
  assert.equal(arc.archive.kind, "storage");
  assert.equal(
    arc.archive.location,
    sourceArtifactKey({
      fips: "04021",
      configCommit: COMMIT_A,
      sourceId: "assessor",
      runId: arc.runId,
      recordIndex: 1,
    }),
  );
  assert.equal(arc.cleanupEligible, false);
  assert.equal(arc.retainedBy.length, 3);

  await setTx(dsKey, archiveId, "county", "running");
  await setTx(dsKey, archiveId, "county", "completed");
  await setTx(dsKey, archiveId, "tax", "running");
  await setTx(dsKey, archiveId, "tax", "failed", "transient schema mismatch");
  await setTx(dsKey, archiveId, "sales_history", "running");
  await setTx(dsKey, archiveId, "sales_history", "completed");

  const mid = await archive(archiveId);
  assert.equal(mid.cleanupEligible, false);
  assert.deepEqual(mid.retainedBy, [
    transformConsumerId("parcel_detail", "tax"),
  ]);
  assert.equal(
    mid.consumers[transformConsumerId("parcel_detail", "tax")].lastError,
    "transient schema mismatch",
  );

  assert.deepEqual(
    (await work(dsKey, "tax", ["failed"])).items.map((i) => i.archiveId),
    [archiveId],
  );
  await setTx(dsKey, archiveId, "tax", "ready");
  await setTx(dsKey, archiveId, "tax", "running");
  await setTx(dsKey, archiveId, "tax", "completed");

  const done = await archive(archiveId);
  assert.equal(done.cleanupEligible, true);
  assert.deepEqual(done.retainedBy, []);
  assert.equal(
    done.consumers[transformConsumerId("parcel_detail", "tax")].attempts,
    2,
  );
  const store = createArtifactStore({ provider: "filesystem", root });
  const mat = await store.materialize(
    done.archive,
    join(root, "materialized-pinal.zip"),
  );
  assert.equal(
    JSON.parse(await readFile(mat.path, "utf8")).parcel_id,
    "00123-45",
  );
});

test("recovers from crash after receipt, partial notification failure, edited CSV list before ack, and duplicate replay without refetching or losing progress", async (t) => {
  const csvRoot = await mkdtemp(join(tmpdir(), "crash-csv-"));
  t.after(() => rm(csvRoot, { recursive: true, force: true }));
  const listPath = join(csvRoot, "pinal-one.csv");
  await writeFile(listPath, "parcel_id\n00999-01\n");

  let fetches = 0;
  let crashAfterPrepareOnce = true;
  let failDatasetNotifyOnce = true;
  const plan = pinalPlan(COMMIT_A);
  const { h, advance, dsStatus, archive, work, setTx } = await setupFixture(
    t,
    "durable-crash-",
    "pinal",
    pinalConfig(listPath, 1),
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

  await assert.rejects(
    () => advance("assessor", plan),
    /simulated crash after receipt/,
  );
  assert.equal(fetches, 1);
  assert.equal(h.sent.length, 0);

  // Edit CSV list BEFORE retry succeeds; old pending record must still drain!
  await writeFile(listPath, "parcel_id\n00999-01\n00999-02\n");
  await assert.rejects(
    () => advance("assessor", plan),
    /transient notification failure/,
  );
  assert.equal(fetches, 1);
  assert.equal(h.sent.length, 0);

  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
  assert.equal(await dsStatus(dsKey), null);

  await advance("assessor", plan);
  assert.equal(fetches, 1);
  assert.equal((await dsStatus(dsKey)).counts.readyRecords, 1);

  await advance("assessor", plan);
  assert.equal(fetches, 2);
  const ds = await dsStatus(dsKey);
  assert.equal(ds.counts.readyRecords, 2);
  const workerStatus = await h.invoke<{ prepared?: number; expected?: number }>(
    "SourceWorker",
    "pinal~assessor",
    "status",
  );
  assert.equal(workerStatus.prepared, 2);
  assert.equal(workerStatus.expected, 2);

  const archiveId = (await work(dsKey, "county")).items[0].archiveId;
  await setTx(dsKey, archiveId, "county", "completed");
  await setTx(dsKey, archiveId, "tax", "failed", "bad pdf");

  const before = await archive(archiveId);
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
    recordKey: before.recordKey,
    row: before.row,
    archive: before.archive,
    consumers: [
      txSpec("county", "County"),
      txSpec("tax", "Tax"),
      txSpec("sales_history", "Sales History"),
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
  assert.equal(dupPass.readyRecords, 2);

  const dsAfter = await dsStatus(dsKey);
  assert.deepEqual(dsAfter.counts.transforms.county, {
    ready: 1,
    running: 0,
    failed: 0,
    completed: 1,
  });
  assert.deepEqual(dsAfter.counts.transforms.tax, {
    ready: 1,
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
  const plan = sacramentoPlan(COMMIT_A);
  const { advance, archive, work, setTx } = await setupFixture(
    t,
    "durable-permits-",
    "sacramento",
    sacramentoConfig(),
    cli,
  );

  await advance("permits_services1", plan);
  await advance("permits_services5", plan);

  const ds1Key = datasetTrackerKey("06067", "permits_s1", COMMIT_A);
  const ds5Key = datasetTrackerKey("06067", "permits_s5", COMMIT_A);
  const a1 = await archive(
    (await work(ds1Key, "permits_s1")).items[0].archiveId,
  );
  const a5 = await archive(
    (await work(ds5Key, "permits_s5")).items[0].archiveId,
  );
  assert.notEqual(a1.archiveId, a5.archiveId);
  assert.equal(a1.runId, a5.runId);
  assert.equal(a1.recordIndex, a5.recordIndex);
  assert.notEqual(a1.recordKey, a5.recordKey);
  assert.equal(a1.row, sameRow);
  assert.equal(a5.row, sameRow);
  assert.notEqual(a1.sourceId, a5.sourceId);
  const c1 = a1.consumers[transformConsumerId("permits_s1", "permits_s1")];
  const c5 = a5.consumers[transformConsumerId("permits_s5", "permits_s5")];
  assert.equal(c1.kind, "transform");
  assert.equal(c5.kind, "transform");
  assert.equal(c1.publicationGroup, "Property Improvement");
  assert.equal(c5.publicationGroup, "Property Improvement");
  assert.notEqual(c1.consumerId, c5.consumerId);

  await setTx(ds1Key, a1.archiveId, "permits_s1", "completed");
  assert.equal((await archive(a1.archiveId)).cleanupEligible, true);
  assert.equal((await archive(a5.archiveId)).cleanupEligible, false);
});

test("assembled datasets track multi-source prerequisites in either order, share inputs with pass-through, register assembled records idempotently, and retain snapshot and late inputs conservatively", async (t) => {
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

    const plan = hillsboroughPlan(commit);
    const { root, h, advance, dsStatus, archive, work, setTx } =
      await setupFixture(
        t,
        "durable-assemble-",
        "hillsborough",
        hillsboroughConfig(assessorCsv, permitsCsv, 1),
        makeCopyFetchCli(),
      );

    const passKey = datasetTrackerKey("12057", "parcel_detail", commit);
    const asmKey = datasetTrackerKey("12057", "parcel_enriched", commit);
    const setAsm = (
      status: "running" | "failed" | "completed",
      error?: string,
    ) =>
      h.invoke("DatasetTracker", asmKey, "setAssemblyStatus", {
        status,
        error,
      });

    if (order === "assessor-first") {
      await advance("assessor", plan);
      assert.equal((await dsStatus(passKey)).counts.readyRecords, 1);
      const asm1 = await dsStatus(asmKey);
      assert.equal(asm1.assemblyReady, false);
      assert.equal(asm1.assembly?.status, "waiting");
      assert.equal(asm1.counts.readyRecords, 0);
      assert.deepEqual(asm1.missingSources, ["assessor", "permits"]);
      // Waiting assembly cannot transition to failed (must not bypass prerequisite gate).
      await assert.rejects(
        () => setAsm("failed", "too early"),
        /Cannot fail assembly/,
      );

      const rec1Id = (await work(passKey, "county")).items[0].archiveId;
      await setTx(passKey, rec1Id, "county", "completed");
      const sharedRec1 = await archive(rec1Id);
      assert.equal(sharedRec1.cleanupEligible, false);
      assert.deepEqual(sharedRec1.retainedBy, [
        assembleConsumerId("parcel_enriched"),
      ]);

      await advance("assessor", plan);
      assert.deepEqual((await dsStatus(asmKey)).missingSources, ["permits"]);
      await advance("permits", plan);
      assert.equal((await dsStatus(asmKey)).assemblyReady, false);
      await advance("permits", plan);
    } else {
      await advance("permits", plan);
      await advance("permits", plan);
      assert.deepEqual((await dsStatus(asmKey)).missingSources, ["assessor"]);
      await advance("assessor", plan);
      await advance("assessor", plan);
    }

    const asmReady = await dsStatus(asmKey);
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
      await assert.rejects(
        () => setAsm("completed"),
        /Cannot complete assembly/,
      );
      await assert.rejects(
        () =>
          h.invoke("DatasetTracker", asmKey, "registerAssembledRecord", {
            runId: "asm-run-1",
            recordKey: "00123-45",
            archive: { kind: "local", location: join(root, "asm-1.zip") },
          }),
        /Cannot register assembled record/,
      );

      await setAsm("running");
      await setAsm("failed", "assembler crashed");
      await assert.rejects(
        () =>
          h.invoke("DatasetTracker", asmKey, "acknowledgeSourceInputs", {
            sourceId: "assessor",
            offset: 0,
            limit: 10,
          }),
        /assembly.*completed/i,
      );

      await setAsm("running");
      const regInput = {
        runId: "asm-run-1",
        recordKey: "00123-45",
        archive: { kind: "local" as const, location: join(root, "asm-1.zip") },
      };
      const reg1 = await h.invoke<{ archiveId: string; created: boolean }>(
        "DatasetTracker",
        asmKey,
        "registerAssembledRecord",
        regInput,
      );
      const regDup = await h.invoke<{ archiveId: string; created: boolean }>(
        "DatasetTracker",
        asmKey,
        "registerAssembledRecord",
        regInput,
      );
      assert.equal(reg1.created, true);
      assert.equal(regDup.created, false);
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

      const asmArc = await archive(reg1.archiveId);
      assert.equal(asmArc.kind, "assembled");
      assert.equal(asmArc.recordKey, "00123-45");
      assert.equal(asmArc.cleanupEligible, false);
      assert.equal(Object.keys(asmArc.consumers).length, 2);

      await setAsm("completed");
      const replayAfter = await h.invoke<{ created: boolean }>(
        "DatasetTracker",
        asmKey,
        "registerAssembledRecord",
        regInput,
      );
      assert.equal(replayAfter.created, false);
      await assert.rejects(
        () =>
          h.invoke("DatasetTracker", asmKey, "registerAssembledRecord", {
            runId: "asm-run-1",
            recordKey: "00123-99",
            archive: { kind: "local", location: join(root, "asm-99.zip") },
          }),
        /Cannot register new assembled record after assembly completed/,
      );

      // Late source input arriving after assembly starts stays retained!
      await writeFile(assessorCsv, "parcel_id\n00123-45\n00123-46\n00123-99\n");
      await advance("assessor", plan);
      const lateInputs = await work(passKey, "county");
      assert.equal(lateInputs.total, 3);
      const lateArchiveId = lateInputs.items[2].archiveId;
      await setTx(passKey, lateArchiveId, "county", "completed");

      assert.deepEqual(
        await h.invoke("DatasetTracker", asmKey, "acknowledgeSourceInputs", {
          sourceId: "assessor",
          offset: 0,
          limit: 1,
        }),
        { acknowledged: 1, nextOffset: 1 },
      );
      assert.equal(
        (await archive(assessorPage1.archiveIds[0])).cleanupEligible,
        true,
      );
      assert.deepEqual(
        await h.invoke("DatasetTracker", asmKey, "acknowledgeSourceInputs", {
          sourceId: "assessor",
          offset: 1,
          limit: 10,
        }),
        { acknowledged: 1, nextOffset: null },
      );
      const lateStatus = await archive(lateArchiveId);
      assert.equal(lateStatus.cleanupEligible, false);
      assert.deepEqual(lateStatus.retainedBy, [
        assembleConsumerId("parcel_enriched"),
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
  const { advance, dsStatus } = await setupFixture(
    t,
    "durable-bulk-asm-",
    "franklin",
    {
      state: "OH",
      hosts: ["ftp.franklin.example.org"],
      dataGroups: ["County"],
      sources: { bulk_roll: { pacing } },
    },
    makeCopyFetchCli(),
  );

  await advance("bulk_roll", plan);
  const ds = await dsStatus(
    datasetTrackerKey("39049", "roll_records", COMMIT_A),
  );
  assert.equal(ds.counts.readyRecords, 0);
  assert.equal(ds.assemblyReady, true);
  assert.equal(ds.sources?.bulk_roll.recordCount, 1);
  assert.equal(ds.sources?.bulk_roll.sourceComplete, true);
});

test("enforces strict 40-char revision separation, handles dataGroups expansion at unchanged commit without wedging, and fails closed on conflicts", async (t) => {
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

  const { h, advance, dsStatus, archive, work, setTx } = await setupFixture(
    t,
    "durable-rev-",
    "pinal",
    pinalConfig(listPath),
    makeCopyFetchCli(),
  );

  // Start with 2 groups on SHARED_A, then expand to 3 groups on the SAME commit when row 2 arrives.
  const twoGroupPlan: CountyPlan = {
    ...pinalPlan(SHARED_A),
    dataGroups: ["County", "Tax"],
    transforms: {
      county: { dataset: "parcel_detail" },
      tax: { dataset: "parcel_detail" },
    },
    publications: { County: ["county"], Tax: ["tax"] },
  };
  await advance("assessor", twoGroupPlan);
  await writeFile(listPath, "parcel_id\n00123-45\n00123-46\n");
  await advance("assessor", pinalPlan(SHARED_A));
  await advance("assessor", pinalPlan(SHARED_B));

  const dsAKey = datasetTrackerKey("04021", "parcel_detail", SHARED_A);
  const dsBKey = datasetTrackerKey("04021", "parcel_detail", SHARED_B);
  const dsA = await dsStatus(dsAKey);
  assert.equal(dsA.counts.readyRecords, 2);
  assert.equal(dsA.counts.transforms.county.ready, 2);
  assert.equal(dsA.counts.transforms.sales_history.ready, 1);

  const [arcA1, arcA2] = (await work(dsAKey, "county")).items.map(
    (i) => i.archiveId,
  );
  assert.deepEqual(
    (await work(dsAKey, "sales_history")).items.map((i) => i.archiveId),
    [arcA2],
  );
  const arcB = (await work(dsBKey, "county")).items[0].archiveId;
  assert.notEqual(arcA1, arcB);

  for (const transformId of ["county", "tax"])
    await setTx(dsAKey, arcA1, transformId, "completed");
  const statusA = await archive(arcA1);
  const statusB = await archive(arcB);
  assert.equal(statusA.configCommit, SHARED_A);
  assert.equal(statusB.configCommit, SHARED_B);
  assert.equal(statusA.cleanupEligible, true);
  assert.equal(statusB.cleanupEligible, false);

  // Replaying arcA1 under the expanded 3-group plan adds sales_history to BOTH archive and tracker.
  const expandedReplay = await h.invoke<{
    created: boolean;
    status: InputArchiveStatus;
  }>("InputArchive", arcA1, "register", {
    kind: "source",
    configCommit: SHARED_A,
    county: statusA.county,
    sourceId: "assessor",
    runId: statusA.runId,
    recordIndex: 1,
    recordKey: statusA.recordKey,
    row: statusA.row,
    archive: statusA.archive,
    consumers: [
      txSpec("county", "County"),
      txSpec("tax", "Tax"),
      txSpec("sales_history", "Sales History"),
    ],
  });
  assert.equal(expandedReplay.created, false);
  assert.equal(expandedReplay.status.cleanupEligible, false);
  const trackerReplay = await h.invoke<{
    created: boolean;
    readyRecords: number;
  }>("DatasetTracker", dsAKey, "recordPassThrough", {
    meta: dsA.meta,
    archiveId: arcA1,
  });
  assert.equal(trackerReplay.created, false);
  assert.equal(trackerReplay.readyRecords, 2);
  await setTx(dsAKey, arcA1, "sales_history", "completed");
  assert.equal((await archive(arcA1)).cleanupEligible, true);

  await assert.rejects(
    () => setTx(dsAKey, arcA1, "county", "failed", "late failure"),
    /Completed consumer.*cannot transition/,
  );

  // Conflicting publicationGroup for an existing transform fails closed.
  await assert.rejects(
    () =>
      h.invoke("DatasetTracker", dsAKey, "recordPassThrough", {
        meta: {
          ...dsA.meta,
          transforms: [{ transformId: "county", publicationGroup: "Tax" }],
        },
        archiveId: arcA1,
      }),
    /Conflicting dataset metadata/,
  );

  await assert.rejects(
    () =>
      h.invoke("InputArchive", arcA1, "register", {
        kind: "source",
        configCommit: SHARED_A,
        county: statusA.county,
        sourceId: "assessor",
        runId: statusA.runId,
        recordIndex: 1,
        recordKey: statusA.recordKey,
        row: statusA.row,
        archive: { kind: "local", location: "/different/path.zip" },
        consumers: [txSpec("county", "County")],
      }),
    /Conflicting re-registration/,
  );
});

test("stable source-scoped record keys stay distinct across CSV edits, leading zeros, extra fields, and list dates while surviving retries", async (t) => {
  const csvRoot = await mkdtemp(join(tmpdir(), "keys-csv-"));
  t.after(() => rm(csvRoot, { recursive: true, force: true }));
  const listPath = join(csvRoot, "pinal.csv");
  await writeFile(listPath, "parcel_id,suffix\n00001-A,01\n");

  let fetches = 0;
  let crashOnce = true;
  const plan = pinalPlan(COMMIT_A);
  const { advance, archive, work } = await setupFixture(
    t,
    "durable-keys-",
    "pinal",
    pinalConfig(listPath, 10),
    makeCopyFetchCli(() => fetches++),
    {
      beforeInvoke: (service, _key, method) => {
        if (
          service === "DatasetTracker" &&
          method === "recordPassThrough" &&
          crashOnce
        ) {
          crashOnce = false;
          throw Error("transient tracker failure");
        }
      },
    },
  );
  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);

  // Crash during registration then recover without refetching; first row key must stay stable.
  await assert.rejects(
    () => advance("assessor", plan),
    /transient tracker failure/,
  );
  await advance("assessor", plan);
  assert.equal(fetches, 1);
  const firstId = (await work(dsKey, "county")).items[0].archiveId;
  const firstBefore = await archive(firstId);

  // Edit CSV to add new rows: different parcel, same parcel with different suffix,
  // and leading-zero vs non-leading-zero numeric strings (all start a new list run at recordIndex 1).
  await writeFile(
    listPath,
    [
      "parcel_id,suffix",
      "00001-A,01",
      "00002-B,01",
      "00001-A,02",
      "00042,01",
      "42,01",
      "",
    ].join("\n"),
  );
  await advance("assessor", plan);
  assert.equal(fetches, 5);

  const items = (await work(dsKey, "county")).items;
  assert.equal(items.length, 5);
  const records = await Promise.all(items.map((i) => archive(i.archiveId)));
  assert.equal(records[0].recordKey, firstBefore.recordKey);
  assert.equal(new Set(records.map((r) => r.recordKey)).size, 5);
  assert.equal(new Set(records.map((r) => r.archiveId)).size, 5);
  // Both list runs produced recordIndex 1, yet their dataset recordKeys stay distinct and opaque.
  assert.equal(records[0].recordIndex, 1);
  assert.equal(records[1].recordIndex, 1);
  assert.notEqual(records[0].recordKey, records[1].recordKey);
  assert.notEqual(records[0].recordKey, "1");
  assert.deepEqual(
    records.map((r) => r.row),
    [
      '{"parcel_id":"00001-A","suffix":"01"}',
      '{"parcel_id":"00002-B","suffix":"01"}',
      '{"parcel_id":"00001-A","suffix":"02"}',
      '{"parcel_id":"00042","suffix":"01"}',
      '{"parcel_id":"42","suffix":"01"}',
    ],
  );

  // List mode across two different dates: each date starts at recordIndex 1, distinct rows get distinct recordKeys.
  const dateRows: Record<string, string> = {
    "2026-12-02": JSON.stringify({
      request_identifier: "0009007199254740993",
      issued: "2026-12-02",
    }),
    "2026-12-01": JSON.stringify({
      request_identifier: "0009007199254740992",
      issued: "2026-12-01",
    }),
  };
  const dateCli: Cli = async (args) => {
    if (args[0] === "prepare" && args[1] === "list") {
      const from = args[args.indexOf("--from") + 1];
      await writeFile(
        args[args.indexOf("--output-jsonl") + 1],
        dateRows[from] + "\n",
      );
      return {
        ok: true,
        report: { count: 1, portal_total: 1, listed_count: 1 },
      };
    }
    return makeCopyFetchCli()(args);
  };
  const sacCfg = sacramentoConfig();
  sacCfg.sources.permits_services1.backfill = {
    startFrom: "2026-12-02",
    through: "2026-12-01",
  };
  const sacPlan = sacramentoPlan(COMMIT_A);
  const sac = await setupFixture(
    t,
    "durable-dates-",
    "sacramento",
    sacCfg,
    dateCli,
  );
  await sac.advance("permits_services1", sacPlan);
  await sac.advance("permits_services1", sacPlan);
  const sacDsKey = datasetTrackerKey("06067", "permits_s1", COMMIT_A);
  const sacItems = (await sac.work(sacDsKey, "permits_s1")).items;
  assert.equal(sacItems.length, 2);
  const [d1, d2] = await Promise.all(
    sacItems.map((i) => sac.archive(i.archiveId)),
  );
  assert.equal(d1.recordIndex, 1);
  assert.equal(d2.recordIndex, 1);
  assert.notEqual(d1.recordKey, d2.recordKey);
  assert.equal(d1.row, dateRows["2026-12-02"]);
  assert.equal(d2.row, dateRows["2026-12-01"]);
});

test("streams each prepared record immediately while subsequent fetches stall in multi-row batches without re-listing or breaking batch bounds", async (t) => {
  // 1) CSV direct mode with default batchSize (10) and genuinely held second fetch
  const csvRoot = await mkdtemp(join(tmpdir(), "stream-csv-"));
  t.after(() => rm(csvRoot, { recursive: true, force: true }));
  const listPath = join(csvRoot, "pinal.csv");
  await writeFile(listPath, "parcel_id\n00001-A\n00002-B\n00003-C\n");

  let fetches = 0;
  const secondStarted = Promise.withResolvers<void>();
  const releaseSecond = Promise.withResolvers<void>();
  const copyFetch = makeCopyFetchCli();
  const { advance, archive, work } = await setupFixture(
    t,
    "durable-stream-",
    "pinal",
    pinalConfig(listPath), // default batchSize (10), NOT 1
    async (args, timeout, env) => {
      if (++fetches === 2) {
        secondStarted.resolve();
        await releaseSecond.promise;
      }
      return await copyFetch(args, timeout, env);
    },
  );
  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
  const inflight = advance("assessor", pinalPlan(COMMIT_A));
  await secondStarted.promise;

  // Record 1 is already durably ready while fetch 2 is still stalled.
  const whileStalled = await work(dsKey, "county", ["ready"]);
  assert.equal(whileStalled.items.length, 1);
  assert.equal(
    (await archive(whileStalled.items[0].archiveId)).row,
    '{"parcel_id":"00001-A"}',
  );

  releaseSecond.resolve();
  await inflight;
  assert.equal(fetches, 3);
  assert.equal((await work(dsKey, "county", ["ready"])).items.length, 3);

  // 2) Bounded batchSize (2 on 3 rows) stops at batchSize and resumes remaining work on next advance
  const boundedCsv = join(csvRoot, "bounded.csv");
  await writeFile(boundedCsv, "parcel_id\n00101\n00102\n00103\n");
  let boundedFetches = 0;
  const bounded = await setupFixture(
    t,
    "durable-bounded-",
    "pinal",
    pinalConfig(boundedCsv, 2),
    makeCopyFetchCli(() => boundedFetches++),
  );
  await bounded.advance("assessor", pinalPlan(COMMIT_A));
  assert.equal(boundedFetches, 2);
  assert.equal((await bounded.work(dsKey, "county")).items.length, 2);
  assert.equal(bounded.h.sent.at(-1)?.method, "sourceDone");
  assert.equal(
    (bounded.h.sent.at(-1)?.input as { again?: boolean } | undefined)?.again,
    true,
  );
  await bounded.advance("assessor", pinalPlan(COMMIT_A));
  assert.equal(boundedFetches, 3);
  assert.equal((await bounded.work(dsKey, "county")).items.length, 3);
  assert.equal(
    (bounded.h.sent.at(-1)?.input as { again?: boolean } | undefined)?.again,
    false,
  );

  // 3) Date-window list mode streams across multi-row batch while calling `prepare list` only once
  let listCalls = 0;
  let listFetches = 0;
  const listSecondStarted = Promise.withResolvers<void>();
  const listReleaseSecond = Promise.withResolvers<void>();
  const listCli: Cli = async (args, timeout, env) => {
    if (args[0] === "prepare" && args[1] === "list") {
      listCalls++;
      await writeFile(
        args[args.indexOf("--output-jsonl") + 1],
        [
          JSON.stringify({ request_identifier: "0001" }),
          JSON.stringify({ request_identifier: "0002" }),
          JSON.stringify({ request_identifier: "0003" }),
        ].join("\n") + "\n",
      );
      return {
        ok: true,
        report: { count: 3, portal_total: 3, listed_count: 3 },
      };
    }
    if (++listFetches === 2) {
      listSecondStarted.resolve();
      await listReleaseSecond.promise;
    }
    return await copyFetch(args, timeout, env);
  };
  const sac = await setupFixture(
    t,
    "durable-list-stream-",
    "sacramento",
    sacramentoConfig(),
    listCli,
  );
  const sacDsKey = datasetTrackerKey("06067", "permits_s1", COMMIT_A);
  const listInflight = sac.advance(
    "permits_services1",
    sacramentoPlan(COMMIT_A),
  );
  await listSecondStarted.promise;
  assert.equal(
    (await sac.work(sacDsKey, "permits_s1", ["ready"])).items.length,
    1,
  );
  listReleaseSecond.resolve();
  await listInflight;
  assert.equal(listCalls, 1);
  assert.equal(listFetches, 3);
  assert.equal(
    (await sac.work(sacDsKey, "permits_s1", ["ready"])).items.length,
    3,
  );
});

test("streaming multi-row batches preserve failure retry cooldown, rate-limit stop, and mid-batch crash recovery without refetching", async (t) => {
  const csvRoot = await mkdtemp(join(tmpdir(), "stream-edge-"));
  t.after(() => rm(csvRoot, { recursive: true, force: true }));
  const copyFetch = makeCopyFetchCli();
  const plan = pinalPlan(COMMIT_A);
  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);

  // 1) Row 1 fails, rows 2 & 3 succeed and stream; row 1 is NOT retried in the same batch.
  const failCsv = join(csvRoot, "fail.csv");
  await writeFile(failCsv, "parcel_id\n00001-A\n00002-B\n00003-C\n");
  let failAttempts = 0;
  const failFix = await setupFixture(
    t,
    "durable-fail-",
    "pinal",
    pinalConfig(failCsv, 10),
    async (args, timeout, env) => {
      failAttempts++;
      if (failAttempts === 1)
        return { ok: false, report: { error: "temporary 503" } };
      return await copyFetch(args, timeout, env);
    },
  );
  await failFix.advance("assessor", plan);
  assert.equal(failAttempts, 3);
  assert.equal(
    (await failFix.work(dsKey, "county", ["ready"])).items.length,
    2,
  );
  const failStatus = await failFix.h.invoke<{ error?: string }>(
    "SourceWorker",
    "pinal~assessor",
    "status",
  );
  assert.equal(failStatus.error, "Waiting to retry failed preparation");

  // 2) Rate-limit on row 2 stops batch immediately while row 1 is already ready.
  const rlCsv = join(csvRoot, "rl.csv");
  await writeFile(rlCsv, "parcel_id\n00011-A\n00012-B\n00013-C\n");
  let rlAttempts = 0;
  const rlFix = await setupFixture(
    t,
    "durable-rl-",
    "pinal",
    pinalConfig(rlCsv, 10),
    async (args, timeout, env) => {
      rlAttempts++;
      if (rlAttempts === 2)
        return {
          ok: false,
          report: { error_kind: "rate_limited", retry_after_seconds: 120 },
        };
      return await copyFetch(args, timeout, env);
    },
  );
  await rlFix.advance("assessor", plan);
  assert.equal(rlAttempts, 2);
  assert.equal((await rlFix.work(dsKey, "county", ["ready"])).items.length, 1);
  const rlStatus = await rlFix.h.invoke<{ blockedUntil?: number }>(
    "SourceWorker",
    "pinal~assessor",
    "status",
  );
  assert.ok((rlStatus.blockedUntil ?? 0) > 0);

  // 3) Crash mid-batch during row 2 registration after row 1 was already handed off:
  // retry drains row 2 and finishes row 3 in one advance with zero refetches and 3 distinct keys.
  const crashCsv = join(csvRoot, "crash.csv");
  await writeFile(crashCsv, "parcel_id\n00021-A\n00022-B\n00023-C\n");
  let crashFetches = 0;
  let passCalls = 0;
  const crashFix = await setupFixture(
    t,
    "durable-midcrash-",
    "pinal",
    pinalConfig(crashCsv, 10),
    makeCopyFetchCli(() => crashFetches++),
    {
      beforeInvoke: (service, _key, method) => {
        if (
          service === "DatasetTracker" &&
          method === "recordPassThrough" &&
          ++passCalls === 2
        ) {
          throw Error("mid-batch tracker crash");
        }
      },
    },
  );
  await assert.rejects(
    () => crashFix.advance("assessor", plan),
    /mid-batch tracker crash/,
  );
  assert.equal(crashFetches, 2);
  assert.equal(
    (await crashFix.work(dsKey, "county", ["ready"])).items.length,
    1,
  );

  await crashFix.advance("assessor", plan);
  assert.equal(crashFetches, 3);
  const finalItems = (await crashFix.work(dsKey, "county", ["ready"])).items;
  assert.equal(finalItems.length, 3);
  const finalArcs = await Promise.all(
    finalItems.map((i) => crashFix.archive(i.archiveId)),
  );
  assert.equal(new Set(finalArcs.map((a) => a.recordKey)).size, 3);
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
            service,
            key,
            method,
            input,
          }: { service?: string; key: string; method: string; input?: unknown },
        ) => {
          const target = service
            ? ({ name: service } as unknown as typeof datasetTracker)
            : datasetTracker;
          const client = ctx.objectClient(target, key) as Record<
            string,
            (arg?: unknown) => Promise<unknown>
          >;
          return (await client[method](input)) ?? null;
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

    const secondFetchStarted = Promise.withResolvers<void>();
    const releaseSecondFetch = Promise.withResolvers<void>();
    const gateServer = createHttpServer((_req, res) => {
      secondFetchStarted.resolve();
      void releaseSecondFetch.promise.then(() => {
        res.writeHead(200);
        res.end("ok");
      });
    });
    gateServer.listen(0, "127.0.0.1");
    await once(gateServer, "listening");
    const gatePort = (gateServer.address() as { port: number }).port;
    t.after(() => {
      releaseSecondFetch.resolve();
      gateServer.close();
    });

    const pinalCsv = join(root, "pinal.csv");
    const hillsAssessorCsv = join(root, "hills-assessor.csv");
    const hillsPermitsCsv = join(root, "hills-permits.csv");
    await writeFile(pinalCsv, "parcel_id\n00101-A\n00102-B\n");
    await writeFile(hillsAssessorCsv, "parcel_id\n00501\n");
    await writeFile(hillsPermitsCsv, "parcel_id\n00501\n");

    const planReports = {
      pinal: toCliPlanReport(pinalPlan(COMMIT_A)),
      sacramento: toCliPlanReport(sacramentoPlan(COMMIT_B)),
      hillsborough: toCliPlanReport(hillsboroughPlan(COMMIT_C)),
    };
    const fakeCliPath = join(root, "fake-cli.mjs");
    await writeFile(
      fakeCliPath,
      `#!/usr/bin/env node
import { readFileSync, writeFileSync } from "node:fs";
const args = process.argv.slice(2);
if (args[0] === "--version") { process.stdout.write("elephant-cli 2.11.0\\n"); process.exit(0); }
const flag = (k) => args[args.indexOf(k) + 1];
const plans = ${JSON.stringify(planReports)};
if (args[1] === "prepare" && args[2] === "--plan") {
  const report = plans[flag("--county")];
  if (!report) process.exit(2);
  process.stdout.write(JSON.stringify(report));
  process.exit(0);
}
if (args[1] === "prepare" && args[2] === "list") {
  writeFileSync(flag("--output-jsonl"), JSON.stringify({ request_identifier: "00042" }) + "\\n");
  process.stdout.write(JSON.stringify({ command: "prepare", operation: "list", count: 1, portal_total: 1, listed_count: 1 }));
  process.exit(0);
}
if (args[1] === "prepare" && args[2] === "fetch") {
  const raw = readFileSync(flag("--input"), "utf8");
  if (raw.includes("00102-B")) await fetch("http://127.0.0.1:${gatePort}/");
  writeFileSync(flag("--output-zip"), raw);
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
          pinal: { enabled: true, owner: "testnode", ...pinalConfig(pinalCsv) },
          sacramento: {
            enabled: true,
            owner: "testnode",
            ...sacramentoConfig(),
          },
          hillsborough: {
            enabled: true,
            owner: "testnode",
            ...hillsboroughConfig(hillsAssessorCsv, hillsPermitsCsv),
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
    const setTx = (
      key: string,
      archiveId: string,
      transformId: string,
      status: TransformStatus,
      error?: string,
    ) =>
      drive(key, "setTransformStatus", {
        archiveId,
        transformId,
        status,
        error,
      });
    const getArchive = (id: string) =>
      fetch(`${ingress}/InputArchive/${id}/status`).then(
        (res) => res.json() as Promise<InputArchiveStatus>,
      );

    const pinalDsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
    const sac1DsKey = datasetTrackerKey("06067", "permits_s1", COMMIT_B);
    const sac5DsKey = datasetTrackerKey("06067", "permits_s5", COMMIT_B);
    const hillsPassKey = datasetTrackerKey("12057", "parcel_detail", COMMIT_C);
    const hillsAsmKey = datasetTrackerKey("12057", "parcel_enriched", COMMIT_C);

    // Wait until Pinal's 2nd fetch (00102-B) is genuinely stalled in the default batch (10),
    // and assert 1st record (00101-A) is ALREADY ready in real Restate DatasetTracker.
    await secondFetchStarted.promise;
    const stalledPage = await postJson<TransformWorkPage>(
      `/DatasetTracker/${pinalDsKey}/listTransformWork`,
      { transformId: "county", statuses: ["ready"] },
    );
    assert.equal(stalledPage.items.length, 1);
    const firstPinalArc = await getArchive(stalledPage.items[0].archiveId);
    assert.equal(firstPinalArc.row, '{"parcel_id":"00101-A"}');
    assert.notEqual(firstPinalArc.recordKey, "1");
    assert.equal(firstPinalArc.archive.kind, "storage");
    const realStore = createArtifactStore({ provider: "filesystem", root });
    const stalledMat = await realStore.materialize(
      firstPinalArc.archive,
      join(root, "stalled-materialize.zip"),
    );
    assert.equal(
      await readFile(stalledMat.path, "utf8"),
      '{"parcel_id":"00101-A"}',
    );
    releaseSecondFetch.resolve();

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
        pinalDs?.counts.readyRecords === 2 &&
        sac1Ds?.counts.readyRecords === 1 &&
        sac5Ds?.counts.readyRecords === 1 &&
        hillsAsm?.assemblyReady === true
      )
        break;
      await wait(100);
    }

    assert.equal(pinalDs?.counts.readyRecords, 2);

    // Edit Pinal CSV to add a 3rd row (new list run starting at recordIndex 1) and verify
    // all 3 archives keep distinct stable recordKeys on real Restate.
    await writeFile(pinalCsv, "parcel_id\n00101-A\n00102-B\n00103-C\n");
    const parsedCfg = readConfig(await readFile(configPath, "utf8"));
    await postJson("/TestDatasetDriver/call", {
      service: "SourceWorker",
      key: "pinal~assessor",
      method: "advance",
      input: {
        c: { ...parsedCfg.counties.pinal, county: "pinal" },
        plan: pinalPlan(COMMIT_A),
        sourceId: "assessor",
      },
    });
    pinalDs = await fetch(
      `${ingress}/DatasetTracker/${pinalDsKey}/status`,
    ).then((res) => res.json() as Promise<DatasetTrackerStatus | null>);
    assert.equal(pinalDs?.counts.readyRecords, 3);
    const pinalItems = (
      await postJson<TransformWorkPage>(
        `/DatasetTracker/${pinalDsKey}/listTransformWork`,
        { transformId: "county", statuses: ["ready"] },
      )
    ).items;
    assert.equal(pinalItems.length, 3);
    const pinalArcs = await Promise.all(
      pinalItems.map((i) => getArchive(i.archiveId)),
    );
    assert.equal(pinalArcs[0].recordIndex, 1);
    assert.equal(pinalArcs[2].recordIndex, 1);
    assert.equal(new Set(pinalArcs.map((a) => a.recordKey)).size, 3);

    const pinalArcId = pinalItems[0].archiveId;
    await setTx(pinalDsKey, pinalArcId, "county", "completed");
    await setTx(
      pinalDsKey,
      pinalArcId,
      "tax",
      "failed",
      "transient parse error",
    );
    await setTx(pinalDsKey, pinalArcId, "sales_history", "completed");
    const eligMid = await getArchive(pinalArcId);
    assert.equal(eligMid.cleanupEligible, false);
    assert.deepEqual(eligMid.retainedBy, [
      transformConsumerId("parcel_detail", "tax"),
    ]);

    await setTx(pinalDsKey, pinalArcId, "tax", "ready");
    await setTx(pinalDsKey, pinalArcId, "tax", "completed");
    assert.equal((await getArchive(pinalArcId)).cleanupEligible, true);

    const s1Arc = await getArchive(
      (
        await postJson<TransformWorkPage>(
          `/DatasetTracker/${sac1DsKey}/listTransformWork`,
          { transformId: "permits_s1" },
        )
      ).items[0].archiveId,
    );
    const s5Arc = await getArchive(
      (
        await postJson<TransformWorkPage>(
          `/DatasetTracker/${sac5DsKey}/listTransformWork`,
          { transformId: "permits_s5" },
        )
      ).items[0].archiveId,
    );
    assert.notEqual(s1Arc.archiveId, s5Arc.archiveId);
    assert.equal(s1Arc.runId, s5Arc.runId);
    assert.notEqual(s1Arc.recordKey, s5Arc.recordKey);
    assert.equal(s1Arc.row, s5Arc.row);
    assert.notEqual(s1Arc.sourceId, s5Arc.sourceId);

    assert.equal(hillsAsm?.assemblyReady, true);
    const sharedAssessorArcId = (
      await postJson<SourceInputPage>(
        `/DatasetTracker/${hillsAsmKey}/listSourceInputs`,
        { sourceId: "assessor" },
      )
    ).archiveIds[0];
    await setTx(hillsPassKey, sharedAssessorArcId, "county", "completed");
    const beforeAsm = await getArchive(sharedAssessorArcId);
    assert.equal(beforeAsm.cleanupEligible, false);
    assert.deepEqual(beforeAsm.retainedBy, [
      assembleConsumerId("parcel_enriched"),
    ]);

    await drive(hillsAsmKey, "setAssemblyStatus", { status: "running" });
    const regInput = {
      runId: "asm-1",
      recordKey: "00501",
      archive: { kind: "local", location: join(root, "asm-00501.zip") },
    };
    const regA = await drive<{ archiveId: string; created: boolean }>(
      hillsAsmKey,
      "registerAssembledRecord",
      regInput,
    );
    const regADup = await drive<{ archiveId: string; created: boolean }>(
      hillsAsmKey,
      "registerAssembledRecord",
      regInput,
    );
    assert.equal(regA.created, true);
    assert.equal(regADup.created, false);
    assert.equal(regA.archiveId, regADup.archiveId);

    await drive(hillsAsmKey, "setAssemblyStatus", { status: "completed" });
    await drive(hillsAsmKey, "acknowledgeSourceInputs", {
      sourceId: "assessor",
      offset: 0,
      limit: 10,
    });
    assert.equal((await getArchive(sharedAssessorArcId)).cleanupEligible, true);
  },
);
