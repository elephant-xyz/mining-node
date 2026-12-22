import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer as createHttpServer } from "node:http";
import { chmod, mkdir, mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { setTimeout as wait } from "node:timers/promises";
import { TerminalError } from "@restatedev/restate-sdk";
import AdmZip from "adm-zip";
import { readConfig } from "../src/config.ts";
import { openCountyDb } from "../src/county-db.ts";
import type { CountyPlan } from "../src/county-plan.ts";
import { datasets, records } from "../src/county-schema.ts";
import {
  datasetTracker,
  inputArchive,
  transformArtifactKey,
  transformOutputKey,
  type CanonicalCounty,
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
import {
  advanceSource as advance,
  cliFlag,
  countyRows,
  markCountyMigrated,
  COMMIT_A,
  COMMIT_B,
  createRuntimeHarness,
  drainSent,
  fakeTransformReport,
  handleFakeFetch,
  pacing,
  pinalConfig,
  setupSharedNode,
  startRestate,
  tmpRoot,
  validateOk,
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

  const { c, h, runtime } = await setupSharedNode(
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
  await h.invoke("RecordFeeder", "06067", "run", { c, plan });

  const outputs = countyRows(runtime.countyDbs.get("06067")).outputs(
    "Property Improvement",
  );
  assert.equal(outputs.length, 2);
  for (const id of ["slotId", "workId", "location"] as const)
    assert.equal(new Set(outputs.map((o) => o[id])).size, 2);
  assert.deepEqual(outputs.map((o) => o.transformId).sort(), [
    "permits_s1",
    "permits_s5",
  ]);
});

const restateBinary = process.env.RESTATE_SERVER;

test(
  "real Restate server runs pass-through dispatch during blocked 2nd fetch, automatic Tax backoff retry, and multi-source assembly end to end",
  {
    skip: !restateBinary,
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

    const cfg = readConfig(await readFile(configPath, "utf8"));
    markCountyMigrated(root, "pinal", cfg);
    markCountyMigrated(root, "hillsborough", cfg);
    const pinalDb = openCountyDb(root, "04021");
    const hillsDb = openCountyDb(root, "12057");
    t.after(() => {
      pinalDb.$client.close();
      hillsDb.$client.close();
    });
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

    const pinal = countyRows(pinalDb);
    const until = async (what: string, check: () => boolean) => {
      for (const end = Date.now() + 40_000; !check(); await wait(50))
        assert.ok(Date.now() < end, "timed out waiting for " + what);
    };
    const groups = ["County", "Tax", "Sales History"];
    const everyGroupHas = (n: number) => () =>
      groups.every((group) => pinal.outputs(group).length === n);

    await secondStarted.promise;
    await until("record 1 while fetch 2 is blocked", everyGroupHas(1));

    releaseSecond.resolve();
    await until("record 2 in every group", everyGroupHas(2));
    assert.equal(new Set(pinal.outputs("County").map((o) => o.slotId)).size, 2);
    const retried = pinal.outputs("Tax")[1].lineage.inputArchiveId;
    assert.equal(pinal.step(retried, "tax").attempts, 2);

    await until(
      "the joined record",
      () => countyRows(hillsDb).outputs("Tax").length === 1,
    );
    await until("every input to be deleted", () =>
      [pinalDb, hillsDb].every((db) =>
        db
          .select()
          .from(records)
          .all()
          .every((record) => record.cleanupPhase === "deleted"),
      ),
    );
    assert.equal(hillsDb.select().from(datasets).get()?.status, "completed");
  },
);

const smokeCliBin = process.env.ELEPHANT_CLI_BIN;
const smokeSchemaDir = process.env.ELEPHANT_SCHEMA_CACHE_DIR;

test(
  "pinned offline real elephant-cli smoke exercises multi-source prepare assemble -> transform -> validate -> durable handoff and deterministic replay",
  {
    skip: !smokeCliBin || !smokeSchemaDir,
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

    let crashOnce = true;
    const { c, h, runtime } = await setupSharedNode(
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
        beforeRun: (service, _key, name) => {
          if (service !== "RecordWorkflow" || name !== "store-results") return;
          if (!crashOnce) return;
          crashOnce = false;
          throw new TerminalError("stopped after storing the real CLI's ZIP");
        },
      },
    );

    await advance(h, c, plan, "roll");
    await advance(h, c, plan, "sales");
    await drainSent(h, (m) => m.to === "DatasetAssembler");
    const feed = () => h.invoke("RecordFeeder", "12031", "run", { c, plan });
    const db = runtime.countyDbs.get("12031");
    await feed();
    assert.equal(crashOnce, false);
    assert.equal(countyRows(db).outputs("County").length, 0);
    await feed();

    assert.equal(db.select().from(datasets).get()?.status, "completed");
    const outputs = countyRows(db).outputs("County");
    assert.equal(outputs.length, 1);
    const { recordKey, inputKind, assembler } = outputs[0].lineage;
    assert.deepEqual(
      [recordKey, inputKind, assembler, outputs[0].configCommit],
      ["0000060030R", "assembled", "match", pin],
    );
  },
);
