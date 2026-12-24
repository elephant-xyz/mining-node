import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { chmod, mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import test from "node:test";
import { promisify } from "node:util";
import AdmZip from "adm-zip";
import { pinnedCli, planCounty, type CountyPlan } from "../src/county-plan.ts";
import { publications, steps } from "../src/county-schema.ts";
import { validateTransformOutcomeReport } from "../src/dataset-dispatch.ts";
import {
  datasetTracker,
  datasetTrackerKey,
  inputArchive,
  type DatasetTrackerStatus,
} from "../src/input-state.ts";
import { elephantCli, type Cli } from "../src/mortgage-publish.ts";
import {
  COMMIT_A,
  cliFlag,
  fakeTransformOutcomeReport as outcomeReport,
  openMigratedCounty,
  pacing,
  seedRecords,
  setupSharedNode,
  taxOnlyPlan,
  tmpRoot,
} from "./shared-input-harness.ts";

test("manifest outcome provenance matches real CLI county directory spellings (San_Diego, DeKalb) and rejects spaces or wrong casing", () => {
  const sanDiegoPlan: CountyPlan = {
    ...taxOnlyPlan,
    state: "CA",
    county: "san-diego",
    scriptCounty: "san diego",
    fips: "06073",
  };
  const dekalbPlan: CountyPlan = {
    ...sanDiegoPlan,
    state: "GA",
    county: "dekalb",
    scriptCounty: "dekalb",
    fips: "13089",
  };
  const check = (
    plan: CountyPlan,
    county: string,
    outcome: "skipped" | "rejected" = "skipped",
    reason = "NO_QUALIFYING_SALE",
  ) =>
    validateTransformOutcomeReport(
      outcomeReport({
        inputZip: "/tmp/in.zip",
        transform: "tax",
        dataset: "parcel_detail",
        dataGroup: "Tax",
        state: plan.state,
        county,
        commit: COMMIT_A,
        outcome,
        reason,
      }).report,
      plan,
      "parcel_detail",
      "tax",
      "Tax",
      "/tmp/in.zip",
    );

  assert.deepEqual(check(sanDiegoPlan, "San_Diego"), {
    outcome: "skipped",
    reason: "NO_QUALIFYING_SALE",
  });
  assert.deepEqual(check(dekalbPlan, "DeKalb", "rejected", "NO_HOUSE_NUMBER"), {
    outcome: "rejected",
    reason: "NO_HOUSE_NUMBER",
  });
  for (const badCounty of ["San Diego", "San-Diego"])
    assert.throws(() => check(sanDiegoPlan, badCounty), badCounty);
});

test("the CLI adapter throws on a crash and keeps the system error code", async (t) => {
  const root = await tmpRoot(t, "outcome-cli-");
  const script = async (name: string, body: string) => {
    const path = join(root, name);
    await writeFile(path, `#!${process.execPath}\n${body}`);
    await chmod(path, 0o755);
    return elephantCli(path);
  };
  // Exit code 2 is a crash, whatever the output says.
  const crashed = await script(
    "exit2.mjs",
    `process.stdout.write(JSON.stringify({ command: "validate", valid: false, error_count: 1, data_groups: 1 }));
process.exit(2);`,
  );
  await assert.rejects(
    () => crashed(["validate"]),
    (e: NodeJS.ErrnoException) =>
      e.code === undefined && /could not run/.test(e.message),
  );
  await assert.rejects(
    () => elephantCli(join(root, "missing"))(["transform"]),
    (e: NodeJS.ErrnoException) =>
      e.code === "ENOENT" &&
      (e.cause as NodeJS.ErrnoException).code === "ENOENT",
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

const outcomesCliBin =
  process.env.ELEPHANT_OUTCOMES_CLI_BIN ?? process.env.ELEPHANT_CLI_BIN;
const schemaDir = process.env.ELEPHANT_SCHEMA_CACHE_DIR;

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
  await writeJson("property", {
    parcel_identifier: pid,
    property_type: pid === "P-INVALID" ? "NotAValidPropertyType" : "LandParcel",
    property_legal_description_text: null,
  });
  if (pid === "P-INVALID") return;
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

function preparedZip(parcelId: string): Buffer {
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
  "the released elephant-cli's skips, rejections, retries, blocks and validation failures are understood",
  { skip: !outcomesCliBin || !schemaDir, timeout: 120000 },
  async (t) => {
    const root = await tmpRoot(t, "outcome-realcli-");
    const pin = "d8".repeat(20);
    await writeRealOutcomeManifestFixture(root, pin);
    const calls: string[] = [];
    const cli: Cli = async (args, timeout, env) => {
      if (args[0] === "transform") {
        const zip = new AdmZip(cliFlag(args, "--input-zip"));
        const { parcel_id } = JSON.parse(
          zip.readAsText("captures/detail.json"),
        ) as { parcel_id: string };
        calls.push(`${cliFlag(args, "--transform")}:${parcel_id}`);
      }
      return elephantCli(outcomesCliBin!)(args, timeout, {
        HOME: root,
        ELEPHANT_CLI_CONFIGURATIONS: "",
        ELEPHANT_SCHEMA_CACHE_DIR: schemaDir!,
        ELEPHANT_OFFLINE: "1",
        ...env,
      });
    };
    const { stdout: versionOut } = await promisify(execFile)(outcomesCliBin!, [
      "--version",
    ]);
    const cliVersion =
      versionOut.trim().replace(/^elephant-cli /, "") + "-local";
    const { c, h, runtime } = await setupSharedNode(
      root,
      "duval",
      {
        retryMs: 1000,
        state: "FL",
        hosts: ["roll.example.org"],
        dataGroups: ["County", "Sales History", "Tax"],
        publish: { enabled: false, timeoutMs: 60000 },
        sources: { roll: { list: join(root, "unused.csv"), pacing } },
      },
      cli,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      cliVersion,
    );
    t.after(() => runtime.close());
    const plan = await planCounty(pinnedCli(cli, pin), "duval", c);
    const db = openMigratedCounty(t, root, plan);
    const names = ["P-SKIP", "P-REJECT", "P-RETRY", "P-MISUSE", "P-INVALID"];
    const ids = await seedRecords(root, db, plan, names.map(preparedZip), {
      sourceId: "roll",
    });

    await h.invoke("RecordFeeder", plan.fips, "run", { c, plan });

    const all = db.select().from(steps).all();
    const step = (name: string, transform: string) =>
      all.find(
        (s) =>
          s.archiveId === ids[names.indexOf(name)] &&
          s.transformId === transform,
      )!;
    assert.deepEqual(
      names.map((name) => step(name, "property").status),
      ["completed", "completed", "completed", "completed", "rejected"],
    );
    assert.equal(step("P-INVALID", "property").reason, "VALIDATION_FAILED");
    assert.equal(step("P-SKIP", "sales").status, "skipped");
    assert.equal(step("P-SKIP", "sales").reason, "NO_QUALIFYING_SALE");
    assert.equal(step("P-REJECT", "sales").reason, "NO_HOUSE_NUMBER");
    // Writing records and skipping at once is a crash of the script.
    assert.equal(step("P-MISUSE", "sales").reason, "RETRY_EXHAUSTED");
    assert.equal(calls.filter((x) => x === "sales:P-MISUSE").length, 3);
    assert.ok(calls.filter((x) => x === "sales:P-RETRY").length > 3);
    assert.equal(step("P-RETRY", "sales").reason, "TEMPORARY_UNAVAILABLE");
    assert.equal(step("P-RETRY", "sales").unknownAttempts, null);
    const tax = names.map((name) => step(name, "blocked_tax"));
    assert.equal(tax.filter((s) => s.status === "blocked").length, 1);
    assert.equal(tax.filter((s) => s.status === "ready").length, 4);
    assert.equal(await db.$count(publications), 4);
  },
);
