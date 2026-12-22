import { test } from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { existsSync } from "node:fs";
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
import { readConfig, type SharedInputCountyConfig } from "../src/config.ts";
import {
  parseCountyPlan,
  planCounty,
  type AcquiredRecord,
  type CountyPlan,
} from "../src/county-plan.ts";
import { sourceArtifactKey } from "../src/input-state.ts";
import { start } from "../src/main.ts";
import { elephantCli, type Cli } from "../src/mortgage-publish.ts";
import { services } from "../src/services.ts";
import { freePorts } from "./free-ports.ts";

const durableSourcePath = (root: string, record: AcquiredRecord) =>
  join(
    root,
    sourceArtifactKey({
      fips: record.plan.fips,
      configCommit: record.plan.configCommit,
      sourceId: record.sourceId,
      runId: record.runId,
      recordIndex: record.recordIndex,
    }),
  );

type Handlers = Record<
  string,
  (ctx: unknown, input?: unknown) => Promise<unknown>
>;

const handlersOf = (
  definitions: { name: string }[],
  name: string,
): Handlers => {
  const found = definitions.find((d) => d.name === name);
  assert.ok(found, `Missing service definition ${name}`);
  return (found as unknown as { object: Handlers }).object;
};

function fakeCtx(
  key: string,
  replies: Record<string, (target: string, input: unknown) => unknown> = {},
  clock?: () => number,
) {
  const state = new Map<string, unknown>();
  const sent: { to: string; key: string; method: string; input: unknown }[] =
    [];
  let now = Date.parse("2026-12-16T04:00:00Z");
  const current = () => (clock ? clock() : now);
  const client =
    (record: boolean) => (definition: { name: string }, target: string) =>
      new Proxy(
        {},
        {
          get: (_t, method: string) => async (input: unknown) => {
            if (record)
              sent.push({ to: definition.name, key: target, method, input });
            const reply = replies[definition.name + "/" + method];
            return reply ? reply(target, input) : null;
          },
        },
      );
  return {
    key,
    state,
    sent,
    tick: (ms: number) => (now += ms),
    now: current,
    get: async (k: string) => structuredClone(state.get(k) ?? null),
    set: (k: string, v: unknown) => state.set(k, structuredClone(v)),
    clear: (k: string) => state.delete(k),
    stateKeys: async () => [...state.keys()],
    date: { now: async () => current() },
    run: async (_name: string, fn: () => Promise<unknown>) => fn(),
    objectClient: client(false),
    objectSendClient: client(true),
  };
}

const popSourceDone = (ctx: { sent: { method: string; input: unknown }[] }) => {
  const done = ctx.sent.findLast((s) => s.method === "sourceDone");
  assert.ok(done, "expected sourceDone completion message");
  ctx.sent.length = 0;
  return done.input;
};

const COMMIT_A = "a".repeat(40);
const COMMIT_B = "b".repeat(40);
const openGate = () => ({
  acquire: async () => "permit",
  release: async () => {},
  challenge: async () => {},
});

test("one direct input shared by three groups plans via CLI, pins config_commit across reconciles, and schedules one acquisition", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "shared-plan-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const listPath = join(root, "pinal-parcels.csv");
  await writeFile(listPath, "parcel_id\n00123-45\n00123-46\n");

  const cfg = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root },
      counties: {
        pinal: {
          enabled: true,
          owner: "studio",
          state: "AZ",
          hosts: ["assessor.pinal.example.org"],
          dataGroups: ["County", "Tax", "Sales History"],
          sources: {
            assessor: {
              list: listPath,
              pacing: { minGapMs: 1500, concurrency: 1 },
            },
          },
          publish: { enabled: true, dryRun: false },
        },
      },
    }),
  );

  let planCalls = 0;
  const fetchCalls: { args: string[]; env?: NodeJS.ProcessEnv }[] = [];
  const beforeEnv = process.env.ELEPHANT_CLI_CONFIGURATIONS_REF;
  const cli: Cli = async (args, _timeout, env) => {
    if (args[0] === "prepare" && args[1] === "--plan") {
      planCalls++;
      assert.deepEqual(args, [
        "prepare",
        "--plan",
        "--state",
        "AZ",
        "--county",
        "pinal",
        "--data-group",
        "County",
        "--data-group",
        "Tax",
        "--data-group",
        "Sales History",
      ]);
      return {
        ok: true,
        report: {
          command: "prepare",
          operation: "plan",
          ok: true,
          input: {
            state: "AZ",
            county: "Pinal",
            data_groups: ["County", "Tax", "Sales History"],
          },
          version: 1,
          config_commit: planCalls === 1 ? COMMIT_A : COMMIT_B,
          sources: {
            assessor: { mode: "direct", host: "assessor.pinal.example.org" },
          },
          datasets: {
            parcel_detail: { sources: ["assessor"] },
          },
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
      };
    }
    if (args[0] === "prepare" && args[1] === "fetch") {
      fetchCalls.push({ args, env });
      const out = args[args.indexOf("--output-zip") + 1];
      const inputPath = args[args.indexOf("--input") + 1];
      await writeFile(out, await readFile(inputPath));
      return { ok: true, report: { command: "prepare", operation: "fetch" } };
    }
    throw Error("Unexpected CLI command: " + args.join(" "));
  };

  const runtime = services(cfg, "http://127.0.0.1:1", async () => cfg, {
    root,
    resolve: async () => ({ cli, version: "2.11.0" }),
    gate: openGate,
  });
  t.after(() => runtime.close());

  const fleet = handlersOf(runtime.definitions, "HarvestFleet");
  const sourceWorker = handlersOf(runtime.definitions, "SourceWorker");
  const ctx = fakeCtx("studio");

  // First reconcile plans once and schedules ONE source worker plus three canonical group publishers.
  await fleet.reconcile(ctx);
  assert.equal(planCalls, 1);
  assert.deepEqual(
    ctx.sent.map((s) => [s.to, s.key, s.method]),
    [
      ["SourceWorker", "pinal~assessor", "advance"],
      ["SharedPublisher", "04021~county", "nudge"],
      ["SharedPublisher", "04021~tax", "nudge"],
      ["SharedPublisher", "04021~sales_history", "nudge"],
    ],
  );
  const pinnedPlan = (await fleet.plan(ctx, "pinal")) as {
    configCommit: string;
    sources: Record<string, { mode: string; host: string }>;
  };
  assert.equal(pinnedPlan.configCommit, COMMIT_A);
  assert.deepEqual(Object.keys(pinnedPlan.sources), ["assessor"]);

  // Losing the shared ownership marker after dispatch must fence acquisition.
  const marker = join(root, "progress/owners/pinal.json");
  const claimed = await readFile(marker);
  await writeFile(marker, "{}");
  const stale = fakeCtx("pinal~assessor", {}, ctx.now);
  await sourceWorker.advance(stale, ctx.sent[0].input);
  assert.equal(fetchCalls.length, 0);
  assert.match(
    ((await sourceWorker.status(stale)) as { error: string }).error,
    /Assignment changed/,
  );
  await writeFile(marker, claimed);

  // Execute the scheduled SourceWorker and confirm real fetch runs with pinned commit env only.
  const workerCtx = fakeCtx("pinal~assessor", {}, ctx.now);
  await sourceWorker.advance(workerCtx, ctx.sent[0].input);
  assert.equal(fetchCalls.length, 2);
  for (const call of fetchCalls) {
    assert.ok(!call.args.includes("--data-group"));
    assert.equal(call.args[call.args.indexOf("--state") + 1], "AZ");
    assert.equal(call.args[call.args.indexOf("--county") + 1], "pinal");
    assert.equal(call.args[call.args.indexOf("--source") + 1], "assessor");
    assert.equal(call.env?.ELEPHANT_CLI_CONFIGURATIONS_REF, COMMIT_A);
  }
  assert.equal(process.env.ELEPHANT_CLI_CONFIGURATIONS_REF, beforeEnv);

  // Deliver completion back to fleet, advance time, and reconcile again:
  // pinned plan survives reconcile (no second prepare --plan call, still COMMIT_A).
  await fleet.sourceDone(ctx, popSourceDone(workerCtx));
  ctx.sent.length = 0;
  ctx.tick(60000);
  await fleet.reconcile(ctx);
  assert.equal(planCalls, 1);
  assert.equal(
    ((await fleet.plan(ctx, "pinal")) as { configCommit: string }).configCommit,
    COMMIT_A,
  );
});

test("accepts standard CLI envelope fields and rejects malformed plans, non-full SHAs, bad references, unsupported CLI, and conflicting canonical FIPS", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "shared-plan-invalid-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const listPath = join(root, "ids.csv");
  await writeFile(listPath, "parcel_id\n100\n");

  const makeCfg = (counties: Record<string, unknown>) =>
    readConfig(
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root },
        counties,
      }),
    );

  const pinalCfg = makeCfg({
    pinal: {
      enabled: true,
      owner: "studio",
      state: "AZ",
      hosts: ["assessor.pinal.example.org"],
      dataGroups: ["County", "Tax"],
      sources: { assessor: { list: listPath } },
    },
  });
  const pinal = pinalCfg.counties.pinal as SharedInputCountyConfig;

  const validReport = () => ({
    command: "prepare",
    operation: "plan",
    ok: true,
    passed: true,
    cli_version: "2.11.0",
    schema_version: 1,
    duration_ms: 17,
    warnings: [],
    input: {
      state: "AZ",
      county: "Pinal",
      data_groups: ["Tax", "County"],
    },
    version: 1,
    config_commit: COMMIT_A,
    sources: {
      assessor: { mode: "direct", host: "assessor.pinal.example.org" },
    },
    datasets: {
      parcels: { sources: ["assessor"], assemble: null },
    },
    transforms: {
      property: { dataset: "parcels" },
      taxes: { dataset: "parcels" },
    },
    publications: {
      County: ["property"],
      Tax: ["taxes"],
    },
  });

  // Standard CLI envelope fields and assemble: null are accepted cleanly.
  const accepted = parseCountyPlan(validReport(), "pinal", pinal);
  assert.equal(accepted.configCommit, COMMIT_A);
  assert.equal(accepted.fips, "04021");
  assert.equal(accepted.datasets.parcels.assemble, undefined);

  // Older CLI plans omit this field. Group names match the publication
  // labels and the order of a composite record key is significant.
  assert.equal(Object.hasOwn(accepted, "publicationIdentities"), false);
  const fields = {
    County: ["county_code", "parcel_identifier"],
    Tax: ["parcel_identifier"],
  };
  const withIdentities = (publication_identities: unknown) =>
    parseCountyPlan(
      { ...validReport(), publication_identities },
      "pinal",
      pinal,
    );
  assert.deepEqual(withIdentities(fields).publicationIdentities, fields);
  for (const invalid of [
    null,
    {},
    [],
    { tax: ["parcel_identifier"] },
    { "Sales History": ["parcel_identifier"] },
    { Tax: "parcel_identifier" },
    { Tax: [] },
    { Tax: [""] },
    { Tax: ["year", "year"] },
    { Tax: ["tax.year"] },
    { Tax: ["x".repeat(129)] },
    { Tax: [42] },
  ]) {
    assert.throws(
      () => withIdentities(invalid),
      /publication_identities/,
      JSON.stringify(invalid),
    );
  }

  // Reject failed envelopes, wrong command/operation/version, non-full SHAs, bad input,
  // unrelated groups, missing groups, bad references, and multi-source missing assembler.
  const badPlans: [string, (r: Record<string, unknown>) => void][] = [
    ["ok: false", (r) => (r.ok = false)],
    ["passed: false", (r) => (r.passed = false)],
    ["error present", (r) => (r.error = "boom")],
    ["error_kind present", (r) => (r.error_kind = "invalid_input")],
    ["wrong operation", (r) => (r.operation = "fetch")],
    ["wrong command", (r) => (r.command = "transform")],
    ["wrong version", (r) => (r.version = 2)],
    ["short SHA", (r) => (r.config_commit = "a".repeat(12))],
    ["branch name SHA", (r) => (r.config_commit = "main")],
    ["local ref SHA", (r) => (r.config_commit = "local")],
    ["uppercase SHA", (r) => (r.config_commit = "A".repeat(40))],
    [
      "state mismatch",
      (r) => ((r.input as Record<string, unknown>).state = "CA"),
    ],
    [
      "county mismatch",
      (r) => ((r.input as Record<string, unknown>).county = "Maricopa"),
    ],
    [
      "extra input data_group",
      (r) =>
        ((r.input as Record<string, unknown>).data_groups = [
          "County",
          "Tax",
          "Sales History",
        ]),
    ],
    [
      "unrelated publication group",
      (r) => {
        (r.transforms as Record<string, unknown>).sales = {
          dataset: "parcels",
        };
        (r.publications as Record<string, unknown>)["Sales History"] = [
          "sales",
        ];
      },
    ],
    [
      "missing requested publication group",
      (r) => {
        delete (r.publications as Record<string, unknown>).Tax;
        delete (r.transforms as Record<string, unknown>).taxes;
      },
    ],
    [
      "unknown source reference",
      (r) =>
        ((r.datasets as Record<string, unknown>).parcels = {
          sources: ["missing_source"],
        }),
    ],
    [
      "unknown dataset reference",
      (r) =>
        ((r.transforms as Record<string, unknown>).property = {
          dataset: "missing_dataset",
        }),
    ],
    [
      "unknown transform reference",
      (r) =>
        ((r.publications as Record<string, unknown>).County = [
          "missing_transform",
        ]),
    ],
    [
      "unreferenced source",
      (r) =>
        ((r.sources as Record<string, unknown>).extra = {
          mode: "direct",
          host: "assessor.pinal.example.org",
        }),
    ],
    [
      "unreferenced dataset",
      (r) =>
        ((r.datasets as Record<string, unknown>).unused = {
          sources: ["assessor"],
        }),
    ],
    [
      "unreferenced transform",
      (r) =>
        ((r.transforms as Record<string, unknown>).unused = {
          dataset: "parcels",
        }),
    ],
    [
      "transform shared by two publications",
      (r) => {
        delete (r.transforms as Record<string, unknown>).taxes;
        (r.publications as Record<string, unknown>).Tax = ["property"];
      },
    ],
    [
      "multi-source dataset without assembler",
      (r) => {
        (r.sources as Record<string, unknown>).second = {
          mode: "direct",
          host: "assessor.pinal.example.org",
        };
        (r.datasets as Record<string, unknown>).parcels = {
          sources: ["assessor", "second"],
        };
      },
    ],
    [
      "non-FQDN source host",
      (r) =>
        ((r.sources as Record<string, unknown>).assessor = {
          mode: "direct",
          host: "assessor",
        }),
    ],
    [
      "extra alternate field on source",
      (r) =>
        ((r.sources as Record<string, unknown>).assessor = {
          mode: "direct",
          host: "assessor.pinal.example.org",
          fallback: "other",
        }),
    ],
    [
      "abbreviated array sources instead of map",
      (r) => (r.sources = ["assessor"]),
    ],
  ];

  for (const [label, mutate] of badPlans) {
    const report = validReport() as Record<string, unknown>;
    mutate(report);
    assert.throws(
      () => parseCountyPlan(report, "pinal", pinal),
      Error,
      `Expected rejection for: ${label}`,
    );
  }

  // Unsupported CLI (throws) and failed CLI (ok: false) are rejected and never fall back to legacy.
  await assert.rejects(
    planCounty(
      async () => {
        throw Error("unexpected argument '--plan'");
      },
      "pinal",
      pinal,
    ),
    /Unsupported or failed CLI/,
  );
  await assert.rejects(
    planCounty(
      async () => ({
        ok: false,
        report: { command: "prepare", error: "manifest not found" },
      }),
      "pinal",
      pinal,
    ),
    /prepare --plan failed/,
  );

  // Conflicting canonical FIPS / identity rejected in HarvestFleet before any CLI or owner lock.
  let cliCalled = false;
  const conflictingCfg = makeCfg({
    pinal: {
      enabled: true,
      owner: "studio",
      state: "AZ",
      fips: "04013", // Maricopa FIPS conflicts with Pinal name!
      hosts: ["assessor.pinal.example.org"],
      dataGroups: ["County"],
      sources: { assessor: { list: listPath } },
    },
    "wrong-state-fips": {
      enabled: true,
      owner: "studio",
      state: "AZ",
      fips: "06073", // CA San Diego FIPS in AZ!
      hosts: ["assessor.pinal.example.org"],
      dataGroups: ["County"],
      sources: { assessor: { list: listPath } },
    },
    "unknown-county": {
      enabled: true,
      owner: "studio",
      state: "AZ",
      hosts: ["assessor.pinal.example.org"],
      dataGroups: ["County"],
      sources: { assessor: { list: listPath } },
    },
  });
  const runtime = services(
    conflictingCfg,
    "http://127.0.0.1:1",
    async () => conflictingCfg,
    {
      root,
      resolve: async () => ({
        cli: async () => {
          cliCalled = true;
          return { ok: true, report: validReport() };
        },
        version: "2.11.0",
      }),
    },
  );
  t.after(() => runtime.close());
  const fleet = handlersOf(runtime.definitions, "HarvestFleet");
  const ctx = fakeCtx("studio");
  await fleet.reconcile(ctx);
  assert.equal(cliCalled, false);
  assert.equal(ctx.sent.length, 0);
  assert.equal(existsSync(join(root, "progress/owners/pinal.json")), false);
  const status = (await fleet.status(ctx)) as {
    counties: Record<string, string>;
  };
  assert.match(status.counties.pinal, /conflicts with FIPS/);
  assert.match(
    status.counties["wrong-state-fips"],
    /does not match any county/,
  );
  assert.match(status.counties["unknown-county"], /Unknown canonical county/);

  // Two enabled shared-input entries resolving to the same canonical FIPS also conflict.
  const duplicateCanonical = makeCfg({
    pinal: {
      enabled: true,
      owner: "studio",
      state: "AZ",
      hosts: ["assessor.pinal.example.org"],
      dataGroups: ["County"],
      sources: { assessor: { list: listPath } },
    },
    "pinal-az": {
      enabled: true,
      owner: "studio",
      state: "AZ",
      hosts: ["assessor.pinal.example.org"],
      dataGroups: ["Tax"],
      sources: { assessor: { list: listPath } },
    },
  });
  const dupRuntime = services(
    duplicateCanonical,
    "http://127.0.0.1:1",
    async () => duplicateCanonical,
    {
      root,
      resolve: async () => ({
        cli: async (args) => {
          const groups: string[] = [];
          for (let i = 0; i < args.length; i++)
            if (args[i] === "--data-group") groups.push(args[i + 1]);
          return {
            ok: true,
            report: {
              command: "prepare",
              input: { state: "AZ", county: "Pinal", data_groups: groups },
              version: 1,
              config_commit: COMMIT_A,
              sources: {
                assessor: {
                  mode: "direct",
                  host: "assessor.pinal.example.org",
                },
              },
              datasets: { parcels: { sources: ["assessor"] } },
              transforms: { t: { dataset: "parcels" } },
              publications: { [groups[0]]: ["t"] },
            },
          };
        },
        version: "2.11.0",
      }),
    },
  );
  t.after(() => dupRuntime.close());
  const dupFleet = handlersOf(dupRuntime.definitions, "HarvestFleet");
  const dupCtx = fakeCtx("studio");
  await dupFleet.reconcile(dupCtx);
  assert.equal(dupCtx.sent.length, 0);
  const dupStatus = (await dupFleet.status(dupCtx)) as {
    counties: Record<string, string>;
  };
  assert.match(dupStatus.counties.pinal, /canonical FIPS 04021/);
  assert.match(dupStatus.counties["pinal-az"], /canonical FIPS 04021/);
});

test("enforces narrowed host consent, mode contracts, and browser/credential isolation across all planned sources including inherited defaults so bad input/credentials cannot start any fetch", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "shared-preflight-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const goodCsv = join(root, "good.csv");
  const badCsv = join(root, "bad.csv");
  const missingCsv = join(root, "missing.csv");
  await writeFile(goodCsv, "parcel_id\n100\n");
  await writeFile(badCsv, "parcel_id,name\n100\n"); // mismatched columns

  const profA = join(root, "prof-a");
  const profMissing = join(root, "prof-missing");
  await writeFile(join(root, "dummy"), "");
  const { mkdir } = await import("node:fs/promises");
  await mkdir(profA, { recursive: true });
  await writeFile(
    join(profA, "DevToolsActivePort"),
    "9222\n/devtools/browser/1234-abcd\n",
  );

  const twoSourcePlan = (
    s1: { mode: string; host: string },
    s2: { mode: string; host: string },
  ) => ({
    command: "prepare",
    input: {
      state: "CA",
      county: "Sacramento",
      data_groups: ["Property Improvement"],
    },
    version: 1,
    config_commit: COMMIT_A,
    sources: {
      permits_services1: s1,
      permits_services5: s2,
    },
    datasets: {
      permits_s1: { sources: ["permits_services1"] },
      permits_s5: { sources: ["permits_services5"] },
    },
    transforms: {
      permits_s1: { dataset: "permits_s1" },
      permits_s5: { dataset: "permits_s5" },
    },
    publications: {
      "Property Improvement": ["permits_s1", "permits_s5"],
    },
  });

  async function runReconcile(
    counties: Record<string, unknown>,
    planReport: Record<string, unknown>,
  ) {
    const cfg = readConfig(
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root },
        counties,
      }),
    );
    let fetches = 0;
    let plans = 0;
    const cli: Cli = async (args) => {
      if (args[0] === "prepare" && args[1] === "--plan") {
        plans++;
        return { ok: true, report: planReport };
      }
      fetches++;
      return { ok: true, report: {} };
    };
    const runtime = services(cfg, "http://127.0.0.1:1", async () => cfg, {
      root,
      resolve: async () => ({ cli, version: "2.11.0" }),
    });
    t.after(() => runtime.close());
    const fleet = handlersOf(runtime.definitions, "HarvestFleet");
    const ctx = fakeCtx("studio");
    await fleet.reconcile(ctx);
    const status = (await fleet.status(ctx)) as {
      counties: Record<string, string>;
    };
    return {
      sent: ctx.sent,
      status: status.counties,
      fetches,
      plans: () => plans,
      reconcileAgain: () => fleet.reconcile(ctx),
    };
  }

  // 1. Narrowed host consent violation: county consents both hosts, but permits_services1
  // narrows consent to services1 only while plan asks for services5.
  {
    const res = await runReconcile(
      {
        sacramento: {
          enabled: true,
          owner: "studio",
          state: "CA",
          hosts: [
            "services1.arcgis.example.org",
            "services5.arcgis.example.org",
          ],
          dataGroups: ["Property Improvement"],
          backfill: { startFrom: "2026-12-01", through: "2026-11-30" },
          sources: {
            permits_services1: { hosts: ["services1.arcgis.example.org"] },
            permits_services5: { hosts: ["services5.arcgis.example.org"] },
          },
        },
      },
      twoSourcePlan(
        { mode: "list", host: "services5.arcgis.example.org" },
        { mode: "list", host: "services5.arcgis.example.org" },
      ),
    );
    assert.equal(res.sent.length, 0);
    assert.equal(res.fetches, 0);
    assert.match(res.status.sacramento, /not in consented hosts/);
    // Valid plan stays pinned across reconcile even while preflight fails (no 5s re-plan storm).
    await res.reconcileAgain();
    assert.equal(res.plans(), 1);
    assert.equal(res.sent.length, 0);
  }

  // 2. Bad direct CSV input on ONE source prevents ANY source of the county from starting.
  for (const list of [badCsv, missingCsv]) {
    const res = await runReconcile(
      {
        sacramento: {
          enabled: true,
          owner: "studio",
          state: "CA",
          hosts: [
            "services1.arcgis.example.org",
            "services5.arcgis.example.org",
          ],
          dataGroups: ["Property Improvement"],
          sources: {
            permits_services1: { list: goodCsv },
            permits_services5: { list },
          },
        },
      },
      twoSourcePlan(
        { mode: "direct", host: "services1.arcgis.example.org" },
        { mode: "direct", host: "services5.arcgis.example.org" },
      ),
    );
    assert.equal(res.sent.length, 0);
    assert.equal(res.fetches, 0);
    assert.match(res.status.sacramento, /^config error:/);
  }

  // 3. Mode contracts: direct without list, list with CSV file, list without dates, bulk with inherited dates.
  {
    const noDirectList = await runReconcile(
      {
        sacramento: {
          enabled: true,
          owner: "studio",
          state: "CA",
          hosts: [
            "services1.arcgis.example.org",
            "services5.arcgis.example.org",
          ],
          dataGroups: ["Property Improvement"],
          backfill: { startFrom: "2026-12-01", through: "2026-11-30" },
          sources: { permits_services1: { list: goodCsv } },
        },
      },
      twoSourcePlan(
        { mode: "direct", host: "services1.arcgis.example.org" },
        { mode: "direct", host: "services5.arcgis.example.org" }, // inherits defaults -> no list!
      ),
    );
    assert.equal(noDirectList.sent.length, 0);
    assert.match(
      noDirectList.status.sacramento,
      /direct mode requires a CSV list/,
    );

    const listModeWithCsv = await runReconcile(
      {
        sacramento: {
          enabled: true,
          owner: "studio",
          state: "CA",
          hosts: [
            "services1.arcgis.example.org",
            "services5.arcgis.example.org",
          ],
          dataGroups: ["Property Improvement"],
          backfill: { startFrom: "2026-12-01", through: "2026-11-30" },
          sources: { permits_services1: { list: goodCsv } },
        },
      },
      twoSourcePlan(
        { mode: "list", host: "services1.arcgis.example.org" },
        { mode: "list", host: "services5.arcgis.example.org" },
      ),
    );
    assert.equal(listModeWithCsv.sent.length, 0);
    assert.match(
      listModeWithCsv.status.sacramento,
      /list mode cannot use a direct CSV/,
    );

    const listModeNoDates = await runReconcile(
      {
        sacramento: {
          enabled: true,
          owner: "studio",
          state: "CA",
          hosts: [
            "services1.arcgis.example.org",
            "services5.arcgis.example.org",
          ],
          dataGroups: ["Property Improvement"],
        },
      },
      twoSourcePlan(
        { mode: "list", host: "services1.arcgis.example.org" },
        { mode: "list", host: "services5.arcgis.example.org" },
      ),
    );
    assert.equal(listModeNoDates.sent.length, 0);
    assert.match(
      listModeNoDates.status.sacramento,
      /requires a recent or backfill/,
    );

    const bulkInheritedDates = await runReconcile(
      {
        sacramento: {
          enabled: true,
          owner: "studio",
          state: "CA",
          hosts: [
            "services1.arcgis.example.org",
            "services5.arcgis.example.org",
          ],
          dataGroups: ["Property Improvement"],
          backfill: { startFrom: "2026-12-01", through: "2026-11-30" },
        },
      },
      twoSourcePlan(
        { mode: "list", host: "services1.arcgis.example.org" },
        { mode: "bulk", host: "services5.arcgis.example.org" }, // inherits county backfill!
      ),
    );
    assert.equal(bulkInheritedDates.sent.length, 0);
    assert.match(
      bulkInheritedDates.status.sacramento,
      /bulk mode cannot use date schedules/,
    );
  }

  // 4. Shared browser profile inherited by two planned sources (neither explicitly listed in sources) is rejected!
  {
    const sharedBrowser = await runReconcile(
      {
        sacramento: {
          enabled: true,
          owner: "studio",
          state: "CA",
          hosts: [
            "services1.arcgis.example.org",
            "services5.arcgis.example.org",
          ],
          dataGroups: ["Property Improvement"],
          backfill: { startFrom: "2026-12-01", through: "2026-11-30" },
          browserPath: "/chrome",
          profileDir: profA,
        },
      },
      twoSourcePlan(
        { mode: "list", host: "services1.arcgis.example.org" },
        { mode: "list", host: "services5.arcgis.example.org" },
      ),
    );
    assert.equal(sharedBrowser.sent.length, 0);
    assert.match(sharedBrowser.status.sacramento, /shares browser profileDir/);

    // Missing DevToolsActivePort on a single browser profile prevents starting any fetch.
    const brokenBrowser = await runReconcile(
      {
        sacramento: {
          enabled: true,
          owner: "studio",
          state: "CA",
          hosts: [
            "services1.arcgis.example.org",
            "services5.arcgis.example.org",
          ],
          dataGroups: ["Property Improvement"],
          backfill: { startFrom: "2026-12-01", through: "2026-11-30" },
          sources: {
            permits_services1: {
              browserPath: "/chrome",
              profileDir: profMissing,
            },
          },
        },
      },
      twoSourcePlan(
        { mode: "list", host: "services1.arcgis.example.org" },
        { mode: "list", host: "services5.arcgis.example.org" },
      ),
    );
    assert.equal(brokenBrowser.sent.length, 0);
    assert.match(brokenBrowser.status.sacramento, /^config error:/);
  }

  // 5. Credentials (login) on an inherited or explicit planned source cannot start any fetch.
  {
    const login = {
      url: "https://services1.arcgis.example.org/signin",
      deniedPath: "/denied",
      region: "us-east-2",
      username: "/sac/user",
      password: "/sac/pass",
    };
    const inheritedBadHostLogin = await runReconcile(
      {
        sacramento: {
          enabled: true,
          owner: "studio",
          state: "CA",
          hosts: [
            "services1.arcgis.example.org",
            "services5.arcgis.example.org",
          ],
          dataGroups: ["Property Improvement"],
          backfill: { startFrom: "2026-12-01", through: "2026-11-30" },
          login,
        },
      },
      twoSourcePlan(
        { mode: "list", host: "services1.arcgis.example.org" },
        { mode: "list", host: "services5.arcgis.example.org" },
      ),
    );
    assert.equal(inheritedBadHostLogin.sent.length, 0);
    assert.match(inheritedBadHostLogin.status.sacramento, /login/i);
  }

  // 6. Cross-county interactiveBrowser conflict with another county's default profileDir (even when
  // the other county overrides a different source).
  {
    const crossCountyInteractive = await runReconcile(
      {
        pinal: {
          enabled: true,
          owner: "studio",
          state: "AZ",
          hosts: ["assessor.pinal.example.org"],
          dataGroups: ["County"],
          operatorBrowser: true,
          interactiveBrowser: true,
          browserPath: "/chrome",
          profileDir: profA,
          sources: {
            other_override: {
              operatorBrowser: true,
              interactiveBrowser: true,
              browserPath: "/chrome",
              profileDir: join(root, "prof-b"),
            },
          },
        },
        sacramento: {
          enabled: true,
          owner: "studio",
          state: "CA",
          hosts: [
            "services1.arcgis.example.org",
            "services5.arcgis.example.org",
          ],
          dataGroups: ["Property Improvement"],
          backfill: { startFrom: "2026-12-01", through: "2026-11-30" },
          sources: {
            permits_services1: { browserPath: "/chrome", profileDir: profA },
          },
        },
      },
      twoSourcePlan(
        { mode: "list", host: "services1.arcgis.example.org" },
        { mode: "list", host: "services5.arcgis.example.org" },
      ),
    );
    assert.equal(
      crossCountyInteractive.sent.filter((s) => s.key.startsWith("sacramento~"))
        .length,
      0,
    );
    assert.match(
      crossCountyInteractive.status.sacramento,
      /dedicated site and profile/,
    );

    // Conversely, a valid neighbour whose override inherits its own county-level interactive
    // browser must NOT block an unrelated county's preflight.
    const unrelatedNeighbour = await runReconcile(
      {
        maricopa: {
          enabled: true,
          owner: "studio",
          state: "AZ",
          hosts: ["assessor.maricopa.example.org"],
          dataGroups: ["County"],
          operatorBrowser: true,
          interactiveBrowser: true,
          browserPath: "/chrome",
          profileDir: profA,
          sources: {
            assessor: { hosts: ["assessor.maricopa.example.org"] },
          },
        },
        pinal: {
          enabled: true,
          owner: "studio",
          state: "AZ",
          hosts: ["assessor.pinal.example.org"],
          dataGroups: ["County"],
          sources: { assessor: { list: goodCsv } },
        },
      },
      {
        command: "prepare",
        input: { state: "AZ", county: "Pinal", data_groups: ["County"] },
        version: 1,
        config_commit: COMMIT_A,
        sources: {
          assessor: { mode: "direct", host: "assessor.pinal.example.org" },
        },
        datasets: { parcels: { sources: ["assessor"] } },
        transforms: { county: { dataset: "parcels" } },
        publications: { County: ["county"] },
      },
    );
    assert.deepEqual(
      unrelatedNeighbour.sent
        .filter((s) => s.key.startsWith("pinal~"))
        .map((s) => s.key),
      ["pinal~assessor"],
    );
    assert.equal(unrelatedNeighbour.status.pinal, "assigned");
  }

  // 7. Acquisition is restricted strictly to planned sources: extra unreferenced source overrides
  // in config.yaml are NOT scheduled.
  {
    const restricted = await runReconcile(
      {
        pinal: {
          enabled: true,
          owner: "studio",
          state: "AZ",
          hosts: ["assessor.pinal.example.org", "unused.pinal.example.org"],
          dataGroups: ["County"],
          sources: {
            assessor: { list: goodCsv },
            unplanned_extra: { list: missingCsv }, // NOT in plan -> ignored!
          },
        },
      },
      {
        command: "prepare",
        input: { state: "AZ", county: "Pinal", data_groups: ["County"] },
        version: 1,
        config_commit: COMMIT_A,
        sources: {
          assessor: { mode: "direct", host: "assessor.pinal.example.org" },
        },
        datasets: { parcels: { sources: ["assessor"] } },
        transforms: { county: { dataset: "parcels" } },
        publications: { County: ["county"] },
      },
    );
    assert.deepEqual(
      restricted.sent.map((s) => s.key),
      ["pinal~assessor"],
    );
    assert.equal(restricted.status.pinal, "assigned");
  }
});

test("two Sacramento feeds schedule independently and failure or challenge of one source does not block the other", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "shared-sacramento-"));
  t.after(() => rm(root, { recursive: true, force: true }));

  let dataGroups = ["Property Improvement"];
  const load = async () =>
    readConfig(
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root },
        counties: {
          sacramento: {
            enabled: true,
            owner: "studio",
            state: "CA",
            hosts: [
              "services1.arcgis.example.org",
              "services5.arcgis.example.org",
            ],
            dataGroups,
            sources: {
              permits_services1: {
                hosts: ["services1.arcgis.example.org"],
                backfill: { startFrom: "2026-12-02", through: "2026-12-01" },
                pacing: { minGapMs: 1500, concurrency: 1 },
              },
              permits_services5: {
                hosts: ["services5.arcgis.example.org"],
                backfill: { startFrom: "2026-12-02", through: "2026-12-01" },
                pacing: { minGapMs: 2500, concurrency: 1 },
              },
            },
          },
        },
      }),
    );

  const initial = await load();
  let failS1 = true;
  const fetchedBySource = new Map<string, string[]>();
  const listedBySource = new Map<string, string[]>();
  let planCount = 0;

  const cli: Cli = async (args, _timeout, env) => {
    const flag = (k: string) => args[args.indexOf(k) + 1];
    if (args[0] === "prepare" && args[1] === "--plan") {
      planCount++;
      const groups: string[] = [];
      for (let i = 0; i < args.length; i++)
        if (args[i] === "--data-group") groups.push(args[i + 1]);
      return {
        ok: true,
        report: {
          command: "prepare",
          input: { state: "CA", county: "Sacramento", data_groups: groups },
          version: 1,
          config_commit: planCount === 1 ? COMMIT_A : COMMIT_B,
          sources: {
            permits_services1: {
              mode: "list",
              host: "services1.arcgis.example.org",
            },
            permits_services5: {
              mode: "list",
              host: "services5.arcgis.example.org",
            },
          },
          datasets: {
            permits_s1: { sources: ["permits_services1"] },
            permits_s5: { sources: ["permits_services5"] },
          },
          transforms: {
            permits_s1: { dataset: "permits_s1" },
            permits_s5: { dataset: "permits_s5" },
          },
          publications: {
            "Property Improvement": ["permits_s1", "permits_s5"],
          },
        },
      };
    }
    const sourceId = flag("--source");
    assert.equal(env?.ELEPHANT_CLI_CONFIGURATIONS_REF, COMMIT_A);
    assert.ok(!args.includes("--data-group"));
    if (args[1] === "list") {
      if (sourceId === "permits_services1" && failS1)
        return {
          ok: false,
          report: { command: "prepare", error: "services1 503 down" },
        };
      const date = flag("--from");
      const list = listedBySource.get(sourceId) ?? [];
      list.push(date);
      listedBySource.set(sourceId, list);
      await writeFile(
        flag("--output-jsonl"),
        JSON.stringify({ request_identifier: `${sourceId}:${date}:1` }) + "\n",
      );
      return {
        ok: true,
        report: { count: 1, portal_total: 1, listed_count: 1 },
      };
    }
    if (args[1] === "fetch") {
      const row = JSON.parse(await readFile(flag("--input"), "utf8")) as {
        request_identifier: string;
      };
      const got = fetchedBySource.get(sourceId) ?? [];
      got.push(row.request_identifier);
      fetchedBySource.set(sourceId, got);
      await writeFile(flag("--output-zip"), row.request_identifier);
      return { ok: true, report: {} };
    }
    throw Error("Unexpected CLI args: " + args.join(" "));
  };

  const runtime = services(initial, "http://127.0.0.1:1", load, {
    root,
    resolve: async () => ({ cli, version: "2.11.0" }),
    gate: openGate,
  });
  t.after(() => runtime.close());

  const fleet = handlersOf(runtime.definitions, "HarvestFleet");
  const sourceWorker = handlersOf(runtime.definitions, "SourceWorker");
  const siteStatuses: Record<string, unknown> = {};
  const ctx = fakeCtx("studio", {
    "SitePacer/status": (target) => siteStatuses[target] ?? null,
  });

  // First reconcile schedules BOTH Sacramento feeds independently.
  await fleet.reconcile(ctx);
  assert.deepEqual(
    ctx.sent.map((s) => s.key),
    ["sacramento~permits_services1", "sacramento~permits_services5"],
  );
  const [send1, send5] = ctx.sent;

  // While busy, a second reconcile does not double-schedule either worker.
  ctx.sent.length = 0;
  ctx.tick(120000);
  await fleet.reconcile(ctx);
  assert.equal(ctx.sent.length, 0);

  // Run both workers: permits_services1 fails, permits_services5 succeeds unblocked!
  const w1 = fakeCtx("sacramento~permits_services1", {}, ctx.now);
  const w5 = fakeCtx("sacramento~permits_services5", {}, ctx.now);
  await sourceWorker.advance(w1, send1.input);
  await sourceWorker.advance(w5, send5.input);

  assert.deepEqual(fetchedBySource.get("permits_services1") ?? [], []);
  assert.deepEqual(fetchedBySource.get("permits_services5"), [
    "permits_services5:2026-12-02:1",
  ]);
  const s1Status = (await sourceWorker.status(w1)) as {
    blockedUntil?: number;
    error?: string;
    prepared?: number;
  };
  assert.ok(
    s1Status.error || s1Status.blockedUntil || (s1Status.prepared ?? 0) === 0,
  );

  // Deliver completions: permits_services5 has another backfill day (again: true).
  await fleet.sourceDone(ctx, popSourceDone(w1));
  await fleet.sourceDone(ctx, popSourceDone(w5));

  // Challenge permits_services1's site ONLY; permits_services5 still schedules and fetches day 2!
  siteStatuses["sacramento~permits_services1"] = { challengedAt: 0 };
  ctx.sent.length = 0;
  await fleet.reconcile(ctx);
  assert.deepEqual(
    ctx.sent.map((s) => s.key),
    ["sacramento~permits_services5"],
  );
  await sourceWorker.advance(w5, ctx.sent[0].input);
  assert.deepEqual(fetchedBySource.get("permits_services5"), [
    "permits_services5:2026-12-02:1",
    "permits_services5:2026-12-01:1",
  ]);

  // Clear challenge on s1, fix s1, and verify s1 recovers independently.
  failS1 = false;
  delete siteStatuses["sacramento~permits_services1"];
  await fleet.sourceDone(ctx, w5.sent.at(-1)!.input);
  ctx.sent.length = 0;
  ctx.tick(60000);
  await fleet.reconcile(ctx);
  assert.ok(ctx.sent.some((s) => s.key === "sacramento~permits_services1"));
  const s1Send = ctx.sent.find(
    (s) => s.key === "sacramento~permits_services1",
  )!;
  await sourceWorker.advance(w1, s1Send.input);
  assert.deepEqual(fetchedBySource.get("permits_services1"), [
    "permits_services1:2026-12-02:1",
  ]);
});

test("keeps independent per-source pacing for two source IDs on the same hostname", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "shared-same-host-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const listPath = join(root, "parcels.csv");
  await writeFile(listPath, "parcel_id\n001\n");

  const cfg = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root },
      counties: {
        pinal: {
          enabled: true,
          owner: "studio",
          state: "AZ",
          hosts: ["assessor.pinal.example.org"],
          dataGroups: ["County", "Tax"],
          sources: {
            parcel_detail: {
              list: listPath,
              pacing: { minGapMs: 5000, dailyCap: 1, concurrency: 1 },
            },
            tax_history: {
              backfill: { startFrom: "2026-12-01", through: "2026-12-01" },
              pacing: {
                group: { name: "provider" },
                dailyCap: 10,
                concurrency: 2,
              },
            },
          },
        },
      },
    }),
  );

  const runtime = services(cfg, "http://127.0.0.1:1", async () => cfg, {
    root,
    resolve: async () => ({
      cli: async (args) => {
        if (args[0] === "prepare" && args[1] === "--plan") {
          return {
            ok: true,
            report: {
              command: "prepare",
              input: {
                state: "AZ",
                county: "Pinal",
                data_groups: ["County", "Tax"],
              },
              version: 1,
              config_commit: COMMIT_A,
              sources: {
                parcel_detail: {
                  mode: "direct",
                  host: "assessor.pinal.example.org",
                },
                tax_history: {
                  mode: "list",
                  host: "assessor.pinal.example.org",
                },
              },
              datasets: {
                parcel_ds: { sources: ["parcel_detail"] },
                tax_ds: { sources: ["tax_history"] },
              },
              transforms: {
                county: { dataset: "parcel_ds" },
                tax: { dataset: "tax_ds" },
              },
              publications: {
                County: ["county"],
                Tax: ["tax"],
              },
            },
          };
        }
        throw Error("Unexpected CLI command: " + args.join(" "));
      },
      version: "2.11.0",
    }),
  });
  t.after(() => runtime.close());

  const pacer = handlersOf(runtime.definitions, "SitePacer");
  let now = Date.parse("2026-12-16T04:00:00Z");
  let seq = 0;
  const gaps: number[] = [];
  function pacerCtx(key: string) {
    const state = new Map<string, unknown>();
    return {
      key,
      state,
      get: async (k: string) => structuredClone(state.get(k) ?? null),
      set: (k: string, v: unknown) => state.set(k, structuredClone(v)),
      date: { now: async () => now },
      objectClient: () => ({
        reserve: async (gap: number) => {
          gaps.push(gap);
          return 0;
        },
      }),
      rand: { uuidv4: () => "lease-" + ++seq },
      run: async (_name: string, fn: () => Promise<unknown>) => fn(),
      console: { warn: () => {} },
    };
  }

  const p1 = pacerCtx("pinal~parcel_detail");
  const p2 = pacerCtx("pinal~tax_history");

  // Legacy acquire without sourceId on a shared-input county is rejected.
  assert.deepEqual(await pacer.acquire(p1, { county: "pinal" }), {
    blocked: true,
  });

  // Acquire on parcel_detail hits dailyCap: 1 and concurrency: 1 on pinal~parcel_detail.
  const d1 = (await pacer.acquire(p1, {
    county: "pinal",
    sourceId: "parcel_detail",
  })) as { id?: string };
  assert.ok(d1.id);
  const d1Second = (await pacer.acquire(p1, {
    county: "pinal",
    sourceId: "parcel_detail",
  })) as { wait?: number };
  assert.ok((d1Second.wait ?? 0) >= 5000);

  // tax_history on the SAME hostname has completely independent pacing (concurrency: 2, minGapMs: 1000).
  const d2 = (await pacer.acquire(p2, {
    county: "pinal",
    sourceId: "tax_history",
  })) as { id?: string };
  assert.ok(d2.id);
  now += 1000;
  const d2Second = (await pacer.acquire(p2, {
    county: "pinal",
    sourceId: "tax_history",
  })) as { id?: string };
  assert.ok(d2Second.id);

  // Challenging parcel_detail does NOT challenge tax_history.
  assert.equal(await pacer.challenge(p1, { id: d1.id! }), true);
  assert.deepEqual(
    await pacer.acquire(p1, { county: "pinal", sourceId: "parcel_detail" }),
    { blocked: true },
  );
  now += 1000;
  await pacer.release(p2, { id: d2.id!, status: 200 });
  const d2Third = (await pacer.acquire(p2, {
    county: "pinal",
    sourceId: "tax_history",
  })) as { id?: string };
  assert.ok(d2Third.id);
  assert.deepEqual(gaps, [1000, 1000, 980]);

  // HarvestFleet respects each source's independent SitePacer status even on the same hostname.
  const fleet = handlersOf(runtime.definitions, "HarvestFleet");
  const fleetCtx = fakeCtx("studio", {
    "SitePacer/status": (target) =>
      target === "pinal~parcel_detail" ? { challengedAt: 0 } : null,
  });
  await fleet.reconcile(fleetCtx);
  assert.deepEqual(
    fleetCtx.sent.map((s) => s.key),
    ["pinal~tax_history"],
  );
});

test("bulk mode acquires once through real subprocess env pinning, invokes 3.3/3.4/3.5 sink boundaries, and drains before re-planning on dataGroups change", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "shared-bulk-"));
  t.after(() => rm(root, { recursive: true, force: true }));

  const fakeCliPath = join(root, "fake-elephant-cli.mjs");
  const logPath = join(root, "cli-invocations.jsonl");
  await writeFile(
    fakeCliPath,
    `#!/usr/bin/env node
import { appendFileSync, readFileSync, writeFileSync } from "node:fs";
const args = process.argv.slice(2);
const flag = (k) => args[args.indexOf(k) + 1];
appendFileSync(${JSON.stringify(logPath)}, JSON.stringify({
  args,
  ref: process.env.ELEPHANT_CLI_CONFIGURATIONS_REF ?? null,
}) + "\\n");
if (args[1] === "prepare" && args[2] === "--plan") {
  const groups = [];
  for (let i = 0; i < args.length; i++) if (args[i] === "--data-group") groups.push(args[i + 1]);
  const commit = groups.includes("Tax") ? ${JSON.stringify(COMMIT_B)} : ${JSON.stringify(COMMIT_A)};
  const transforms = { property: { dataset: "parcels" } };
  const publications = { County: ["property"] };
  if (groups.includes("Tax")) {
    transforms.taxes = { dataset: "parcels" };
    publications.Tax = ["taxes"];
  }
  process.stdout.write(JSON.stringify({
    command: "prepare",
    operation: "plan",
    input: { state: "OH", county: "Franklin", data_groups: groups },
    version: 1,
    config_commit: commit,
    sources: { county_roll: { mode: "bulk", host: "bulk.county.example.org" } },
    datasets: { parcels: { sources: ["county_roll"], assemble: "split_parcels" } },
    transforms,
    publications,
  }));
  process.exit(0);
}
if (args[1] === "prepare" && args[2] === "fetch") {
  writeFileSync(flag("--output-zip"), readFileSync(flag("--input")));
  process.stdout.write(JSON.stringify({ command: "prepare", operation: "fetch" }));
  process.exit(0);
}
process.stderr.write("unexpected args: " + args.join(" "));
process.exit(2);
`,
  );
  await chmod(fakeCliPath, 0o755);

  let dataGroups = ["County"];
  const load = async () =>
    readConfig(
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root },
        counties: {
          franklin: {
            enabled: true,
            owner: "studio",
            state: "OH",
            hosts: ["bulk.county.example.org"],
            dataGroups,
          },
        },
      }),
    );

  const initial = await load();
  const preparedRecords: AcquiredRecord[] = [];

  const beforeRef = process.env.ELEPHANT_CLI_CONFIGURATIONS_REF;
  const realSubprocessCli = elephantCli(fakeCliPath);

  const runtime = services(initial, "http://127.0.0.1:1", load, {
    root,
    resolve: async () => ({ cli: realSubprocessCli, version: "2.11.0-local" }),
    gate: openGate,
    sink: {
      onRecordPrepared: async (record) => {
        preparedRecords.push(record);
      },
    },
  });
  t.after(() => runtime.close());

  const fleet = handlersOf(runtime.definitions, "HarvestFleet");
  const sourceWorker = handlersOf(runtime.definitions, "SourceWorker");
  const ctx = fakeCtx("studio");

  await fleet.reconcile(ctx);
  assert.deepEqual(
    ctx.sent.map((s) => s.key),
    // The assembler is asked too and waits until its sources are complete.
    ["franklin~county_roll", `39049~parcels~${COMMIT_A}`],
  );
  const firstAdvance = ctx.sent[0].input;

  // Execute bulk SourceWorker via real subprocess CLI.
  const workerCtx = fakeCtx("franklin~county_roll", {}, ctx.now);
  await sourceWorker.advance(workerCtx, firstAdvance);

  // Verify per-process env isolation (parent process.env untouched) and subprocess received COMMIT_A.
  assert.equal(process.env.ELEPHANT_CLI_CONFIGURATIONS_REF, beforeRef);
  const invocations = (await readFile(logPath, "utf8"))
    .trim()
    .split("\n")
    .map((line) => JSON.parse(line) as { args: string[]; ref: string | null });
  assert.equal(invocations.length, 2);
  assert.equal(invocations[0].args[2], "--plan");
  assert.equal(invocations[0].ref, beforeRef ?? null);
  assert.equal(invocations[1].args[2], "fetch");
  assert.equal(invocations[1].ref, COMMIT_A);
  assert.ok(!invocations[1].args.includes("--data-group"));

  // Verify 3.3 / 3.4 / 3.5 boundary hook received exact metadata and staged archive exists.
  assert.equal(preparedRecords.length, 1);
  assert.equal(preparedRecords[0].sourceId, "county_roll");
  assert.equal(preparedRecords[0].plan.configCommit, COMMIT_A);
  assert.equal(
    preparedRecords[0].plan.datasets.parcels.assemble,
    "split_parcels",
  );
  assert.equal(
    (JSON.parse(preparedRecords[0].row) as { request_identifier: string })
      .request_identifier,
    "county_roll",
  );
  assert.equal(existsSync(preparedRecords[0].archivePath), false);
  assert.equal(existsSync(durableSourcePath(root, preparedRecords[0])), true);

  // Re-running SourceWorker on the same bulk run does NOT fetch a second time.
  await sourceWorker.advance(workerCtx, firstAdvance);
  assert.equal((await readFile(logPath, "utf8")).trim().split("\n").length, 2);

  // While busy, changing dataGroups drains instead of mixing revisions.
  dataGroups = ["County", "Tax"];
  ctx.sent.length = 0;
  await fleet.reconcile(ctx);
  assert.equal(ctx.sent.length, 0);
  const drainingStatus = (await fleet.status(ctx)) as {
    counties: Record<string, string>;
  };
  assert.equal(drainingStatus.counties.franklin, "draining");
  assert.equal(
    ((await fleet.plan(ctx, "franklin")) as { configCommit: string })
      .configCommit,
    COMMIT_A,
  );

  // Once the in-flight worker completes, reconcile re-plans cleanly to COMMIT_B
  // and advancing the worker re-acquires with COMMIT_B!
  await fleet.sourceDone(ctx, popSourceDone(workerCtx));
  await fleet.reconcile(ctx);
  assert.equal(
    ((await fleet.plan(ctx, "franklin")) as { configCommit: string })
      .configCommit,
    COMMIT_B,
  );
  assert.deepEqual(
    ctx.sent.map((s) => s.key),
    ["franklin~county_roll", `39049~parcels~${COMMIT_B}`],
  );
  await sourceWorker.advance(workerCtx, ctx.sent[0].input);
  assert.equal(preparedRecords.length, 2);
  assert.equal(preparedRecords[1].plan.configCommit, COMMIT_B);
  const allInvocations = (await readFile(logPath, "utf8"))
    .trim()
    .split("\n")
    .map((line) => JSON.parse(line) as { args: string[]; ref: string | null });
  assert.equal(allInvocations.at(-1)?.args[2], "fetch");
  assert.equal(allInvocations.at(-1)?.ref, COMMIT_B);
});

const SHARED_PREFIX_A = "abcdef012345" + "1".repeat(28);
const SHARED_PREFIX_B = "abcdef012345" + "2".repeat(28);

test("direct CSV repin isolates interrupted batches, paths, ledgers, and ready checkpoints across pins sharing a 12-char prefix while preserving same-revision dedup", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "shared-repin-direct-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const listPath = join(root, "pinal.csv");
  await writeFile(listPath, "parcel_id\n00001\n00002\n");

  let generation = 1;
  let planCommit = SHARED_PREFIX_A;
  const makeConfig = () =>
    readConfig(
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root },
        counties: {
          pinal: {
            enabled: true,
            owner: "studio",
            generation,
            state: "AZ",
            hosts: ["assessor.pinal.example.org"],
            dataGroups: ["County"],
            sources: { assessor: { list: listPath, batchSize: 1 } },
          },
        },
      }),
    );

  const initial = makeConfig();
  const calls: { op: string; ref?: string; parcel?: string }[] = [];
  const deliveries: {
    pin: string;
    parcel: string;
    archivePin: string;
    archivePath: string;
    durablePath: string;
  }[] = [];

  const cli: Cli = async (args, _timeout, env) => {
    const flag = (k: string) => args[args.indexOf(k) + 1];
    if (args[0] === "prepare" && args[1] === "--plan") {
      calls.push({ op: "plan", ref: env?.ELEPHANT_CLI_CONFIGURATIONS_REF });
      return {
        ok: true,
        report: {
          command: "prepare",
          operation: "plan",
          input: { state: "AZ", county: "Pinal", data_groups: ["County"] },
          version: 1,
          config_commit: planCommit,
          sources: {
            assessor: { mode: "direct", host: "assessor.pinal.example.org" },
          },
          datasets: { parcels: { sources: ["assessor"] } },
          transforms: { county: { dataset: "parcels" } },
          publications: { County: ["county"] },
        },
      };
    }
    if (args[0] === "prepare" && args[1] === "fetch") {
      const input = JSON.parse(await readFile(flag("--input"), "utf8")) as {
        parcel_id: string;
      };
      const ref = env?.ELEPHANT_CLI_CONFIGURATIONS_REF ?? "";
      calls.push({ op: "fetch", ref, parcel: input.parcel_id });
      await writeFile(
        flag("--output-zip"),
        JSON.stringify({ ref, parcel: input.parcel_id }),
      );
      return { ok: true, report: { command: "prepare", operation: "fetch" } };
    }
    throw Error("Unexpected CLI call: " + args.join(" "));
  };

  const runtime = services(
    initial,
    "http://127.0.0.1:1",
    async () => makeConfig(),
    {
      root,
      resolve: async () => ({ cli, version: "2.11.0-local" }),
      gate: openGate,
      sink: {
        onRecordPrepared: async (record) => {
          const payload = JSON.parse(
            await readFile(record.archivePath, "utf8"),
          ) as { ref: string; parcel: string };
          deliveries.push({
            pin: record.plan.configCommit,
            parcel: (JSON.parse(record.row) as { parcel_id: string }).parcel_id,
            archivePin: payload.ref,
            archivePath: record.archivePath,
            durablePath: durableSourcePath(root, record),
          });
        },
      },
    },
  );
  t.after(() => runtime.close());

  const fleet = handlersOf(runtime.definitions, "HarvestFleet");
  const sourceWorker = handlersOf(runtime.definitions, "SourceWorker");
  const fleetCtx = fakeCtx("studio");
  const workerCtx = fakeCtx("pinal~assessor", {}, fleetCtx.now);

  // Batch 1 under revision A fetches parcel 00001 only.
  await fleet.reconcile(fleetCtx);
  const advanceA = fleetCtx.sent.shift()!.input;
  await sourceWorker.advance(workerCtx, advanceA);
  await fleet.sourceDone(fleetCtx, popSourceDone(workerCtx));
  assert.equal(deliveries.length, 1);
  assert.equal(deliveries[0].pin, SHARED_PREFIX_A);
  assert.equal(deliveries[0].archivePin, SHARED_PREFIX_A);
  assert.equal(deliveries[0].parcel, "00001");
  const archiveA1 = deliveries[0].archivePath;

  // Bump generation and update owner record so fleet re-plans to revision B.
  generation = 2;
  planCommit = SHARED_PREFIX_B;
  await writeFile(
    join(root, "progress", "owners", "pinal.json"),
    JSON.stringify({ nodeId: "studio", generation: 2 }),
  );
  fleetCtx.sent.length = 0;
  await fleet.reconcile(fleetCtx);
  const advanceB = fleetCtx.sent.find(
    (m) => m.to === "SourceWorker" && m.method === "advance",
  )!.input;

  // Two batches under revision B must fetch both rows cleanly under B (no A replay, no stale ready replay).
  await sourceWorker.advance(workerCtx, advanceB);
  await fleet.sourceDone(fleetCtx, popSourceDone(workerCtx));
  await sourceWorker.advance(workerCtx, advanceB);
  await fleet.sourceDone(fleetCtx, popSourceDone(workerCtx));

  for (const d of deliveries) {
    assert.equal(
      d.archivePin,
      d.pin,
      `archive for ${d.parcel} must belong to ${d.pin}, got ${d.archivePin}`,
    );
  }
  const bDeliveries = deliveries.filter((d) => d.pin === SHARED_PREFIX_B);
  assert.deepEqual(
    bDeliveries.map((d) => d.parcel),
    ["00001", "00002"],
  );
  assert.notEqual(bDeliveries[0].archivePath, archiveA1);
  assert.equal(existsSync(archiveA1), false);
  const durableA1 = deliveries[0].durablePath;
  assert.equal(existsSync(durableA1), true);
  assert.deepEqual(JSON.parse(await readFile(durableA1, "utf8")), {
    ref: SHARED_PREFIX_A,
    parcel: "00001",
  });

  // Re-running completed revision B does zero extra fetches.
  const fetchesBefore = calls.filter((c) => c.op === "fetch").length;
  await sourceWorker.advance(workerCtx, advanceB);
  assert.equal(calls.filter((c) => c.op === "fetch").length, fetchesBefore);

  // Editing the CSV under the SAME revision B preserves same-revision dedup and fetches only the new row.
  await writeFile(listPath, "parcel_id\n00001\n00002\n00003\n");
  await sourceWorker.advance(workerCtx, advanceB);
  const bParcelsAfterEdit = deliveries
    .filter((d) => d.pin === SHARED_PREFIX_B)
    .map((d) => d.parcel);
  assert.deepEqual(bParcelsAfterEdit, ["00001", "00002", "00003"]);
  assert.equal(
    calls.filter((c) => c.op === "fetch" && c.ref === SHARED_PREFIX_B).length,
    3,
  );
});

test("completed direct CSV repin re-acquires under the new pin and recovers stale ready checkpoints only on the same pin", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "shared-repin-ready-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const listPath = join(root, "pinal.csv");
  await writeFile(listPath, "parcel_id\n00001\n00002\n");

  const cfg = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root },
      counties: {
        pinal: {
          enabled: true,
          owner: "studio",
          state: "AZ",
          hosts: ["assessor.pinal.example.org"],
          dataGroups: ["County"],
          retryMs: 60000,
          sources: { assessor: { list: listPath, batchSize: 1 } },
        },
      },
    }),
  );
  const c = { ...cfg.counties.pinal, county: "pinal" };
  const makePlan = (configCommit: string): CountyPlan => ({
    version: 1,
    configCommit,
    state: "AZ",
    county: "pinal",
    scriptCounty: "pinal",
    fips: "04021",
    dataGroups: ["County"],
    sources: {
      assessor: { mode: "direct", host: "assessor.pinal.example.org" },
    },
    datasets: { parcels: { sources: ["assessor"] } },
    transforms: { county: { dataset: "parcels" } },
    publications: { County: ["county"] },
  });

  const fetches: { ref: string; parcel: string }[] = [];
  const deliveries: { pin: string; parcel: string; archiveRef: string }[] = [];
  let failSinkOnce = false;
  const cli: Cli = async (args, _timeout, env) => {
    const flag = (k: string) => args[args.indexOf(k) + 1];
    const input = JSON.parse(await readFile(flag("--input"), "utf8")) as {
      parcel_id: string;
    };
    const ref = env?.ELEPHANT_CLI_CONFIGURATIONS_REF ?? "";
    fetches.push({ ref, parcel: input.parcel_id });
    await writeFile(
      flag("--output-zip"),
      JSON.stringify({ ref, parcel: input.parcel_id }),
    );
    return { ok: true, report: { command: "prepare", operation: "fetch" } };
  };

  const runtime = services(cfg, "http://127.0.0.1:1", async () => cfg, {
    root,
    resolve: async () => ({ cli, version: "2.11.0-local" }),
    gate: openGate,
    sink: {
      onRecordPrepared: async (record) => {
        if (failSinkOnce) {
          failSinkOnce = false;
          throw Error("transient downstream sink failure");
        }
        const payload = JSON.parse(
          await readFile(record.archivePath, "utf8"),
        ) as { ref: string; parcel: string };
        deliveries.push({
          pin: record.plan.configCommit,
          parcel: (JSON.parse(record.row) as { parcel_id: string }).parcel_id,
          archiveRef: payload.ref,
        });
      },
    },
  });
  t.after(() => runtime.close());
  await mkdir(join(root, "progress", "owners"), { recursive: true });
  await writeFile(
    join(root, "progress", "owners", "pinal.json"),
    JSON.stringify({ nodeId: "studio", generation: 1 }),
  );

  const sourceWorker = handlersOf(runtime.definitions, "SourceWorker");
  const workerCtx = fakeCtx("pinal~assessor");
  const advance = (plan: CountyPlan) =>
    sourceWorker.advance(workerCtx, { c, plan, sourceId: "assessor" });
  const planA = makePlan(SHARED_PREFIX_A);
  const planB = makePlan(SHARED_PREFIX_B);
  const planC = makePlan(COMMIT_B);

  // 1. Complete full CSV list under pin A.
  await advance(planA);
  await advance(planA);
  assert.deepEqual(
    deliveries.map((d) => [d.pin, d.parcel, d.archiveRef]),
    [
      [SHARED_PREFIX_A, "00001", SHARED_PREFIX_A],
      [SHARED_PREFIX_A, "00002", SHARED_PREFIX_A],
    ],
  );
  // Re-running completed pin A does nothing.
  await advance(planA);
  assert.equal(fetches.length, 2);

  // 2. Repin to pin B (sharing 12-char prefix) after A completed, with a sink crash on B's row 1
  // leaving a ready:1 checkpoint on disk and blockedUntil in B's worker state.
  failSinkOnce = true;
  await advance(planB);
  assert.equal(fetches.filter((f) => f.ref === SHARED_PREFIX_B).length, 1);
  assert.equal(deliveries.filter((d) => d.pin === SHARED_PREFIX_B).length, 0);
  const bStatusBlocked = (await sourceWorker.status(workerCtx)) as {
    configCommit?: string;
    blockedUntil?: number;
    error?: string;
  };
  assert.equal(bStatusBlocked.configCommit, SHARED_PREFIX_B);
  assert.ok((bStatusBlocked.blockedUntil ?? 0) > workerCtx.now());

  // 3. Pin C must NOT be blocked by B's blockedUntil or see B's stale ready checkpoint.
  await advance(planC);
  assert.deepEqual(
    deliveries.filter((d) => d.pin === COMMIT_B),
    [{ pin: COMMIT_B, parcel: "00001", archiveRef: COMMIT_B }],
  );

  // 4. Returning to pin B before blockedUntil expires stays blocked and mirrors B status.
  await advance(planB);
  assert.equal(
    ((await sourceWorker.status(workerCtx)) as { configCommit?: string })
      .configCommit,
    SHARED_PREFIX_B,
  );
  assert.equal(deliveries.filter((d) => d.pin === SHARED_PREFIX_B).length, 0);

  // 5. After blockedUntil expires, same-pin retry on B recovers ready:1 WITHOUT re-fetching row 1,
  // clears ready, and fetches + delivers row 2.
  workerCtx.tick(61000);
  await advance(planB);
  assert.deepEqual(
    fetches.filter((f) => f.ref === SHARED_PREFIX_B).map((f) => f.parcel),
    ["00001", "00002"],
  );
  assert.deepEqual(
    deliveries.filter((d) => d.pin === SHARED_PREFIX_B),
    [
      { pin: SHARED_PREFIX_B, parcel: "00001", archiveRef: SHARED_PREFIX_B },
      { pin: SHARED_PREFIX_B, parcel: "00002", archiveRef: SHARED_PREFIX_B },
    ],
  );
  // Next advance on completed pin B does zero fetches and zero duplicate deliveries.
  await advance(planB);
  assert.equal(fetches.filter((f) => f.ref === SHARED_PREFIX_B).length, 2);
  assert.equal(deliveries.filter((d) => d.pin === SHARED_PREFIX_B).length, 2);

  // 6. Malformed/traversal configCommit fails closed before creating any directory or touching rev state.
  await advance(makePlan("../escape"));
  assert.match(
    ((await sourceWorker.status(workerCtx)) as { error?: string }).error ?? "",
    /Invalid pinned config commit/,
  );
  assert.equal(
    existsSync(join(root, "prepare-sources", "pinal", "escape")),
    false,
  );
  await advance(planB);
  assert.equal(fetches.filter((f) => f.ref === SHARED_PREFIX_B).length, 2);
});

test("date-mode repin isolates cursors, recent windows, cached lists, receipts, and retries while preserving same-pin retries", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "shared-repin-date-"));
  t.after(() => rm(root, { recursive: true, force: true }));

  const cfg = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root },
      counties: {
        sacramento: {
          enabled: true,
          owner: "studio",
          state: "CA",
          hosts: ["services1.arcgis.example.org"],
          dataGroups: ["Property Improvement"],
          retryMs: 60000,
          sources: {
            permits: {
              recent: { runAt: "02:00", timeZone: "UTC", lookbackDays: 1 },
              backfill: {
                startFrom: "2026-12-01",
                through: "2026-12-01",
                pass: "1",
              },
              batchSize: 2,
            },
          },
        },
      },
    }),
  );
  const c = { ...cfg.counties.sacramento, county: "sacramento" };
  await mkdir(join(root, "progress", "owners"), { recursive: true });
  await writeFile(
    join(root, "progress", "owners", "sacramento.json"),
    JSON.stringify({ nodeId: "studio", generation: 1 }),
  );
  const makePlan = (configCommit: string): CountyPlan => ({
    version: 1,
    configCommit,
    state: "CA",
    county: "sacramento",
    scriptCounty: "sacramento",
    fips: "06067",
    dataGroups: ["Property Improvement"],
    sources: {
      permits: { mode: "list", host: "services1.arcgis.example.org" },
    },
    datasets: { permits: { sources: ["permits"] } },
    transforms: { permits: { dataset: "permits" } },
    publications: { "Property Improvement": ["permits"] },
  });

  const cliCalls: { op: string; ref: string; detail: string }[] = [];
  const deliveries: {
    pin: string;
    id: string;
    archiveRef: string;
    archivePath: string;
    durablePath: string;
  }[] = [];
  let failFirstBFetch = true;
  const cli: Cli = async (args, _timeout, env) => {
    const flag = (k: string) => args[args.indexOf(k) + 1];
    const ref = env?.ELEPHANT_CLI_CONFIGURATIONS_REF ?? "";
    const tag = ref === SHARED_PREFIX_A ? "A" : "B";
    if (args[0] === "prepare" && args[1] === "list") {
      const from = flag("--from");
      cliCalls.push({ op: "list", ref, detail: from });
      const rows =
        from === "2026-12-01"
          ? [
              { request_identifier: `${tag}:${from}:1` },
              { request_identifier: `${tag}:${from}:2` },
            ]
          : [{ request_identifier: `${tag}:${from}:recent` }];
      await writeFile(
        flag("--output-jsonl"),
        rows.map((r) => JSON.stringify(r) + "\n").join(""),
      );
      return {
        ok: true,
        report: {
          command: "prepare",
          operation: "list",
          count: rows.length,
          portal_total: rows.length,
          listed_count: rows.length,
        },
      };
    }
    if (args[0] === "prepare" && args[1] === "fetch") {
      const input = JSON.parse(await readFile(flag("--input"), "utf8")) as {
        request_identifier: string;
      };
      cliCalls.push({ op: "fetch", ref, detail: input.request_identifier });
      if (
        ref === SHARED_PREFIX_B &&
        input.request_identifier === "B:2026-12-01:1" &&
        failFirstBFetch
      ) {
        failFirstBFetch = false;
        return { ok: false, report: { error: "temporary upstream 503" } };
      }
      await writeFile(
        flag("--output-zip"),
        JSON.stringify({ ref, id: input.request_identifier }),
      );
      return { ok: true, report: { command: "prepare", operation: "fetch" } };
    }
    throw Error("Unexpected CLI call: " + args.join(" "));
  };

  const runtime = services(cfg, "http://127.0.0.1:1", async () => cfg, {
    root,
    resolve: async () => ({ cli, version: "2.11.0-local" }),
    gate: openGate,
    sink: {
      onRecordPrepared: async (record) => {
        const payload = JSON.parse(
          await readFile(record.archivePath, "utf8"),
        ) as { ref: string; id: string };
        deliveries.push({
          pin: record.plan.configCommit,
          id: (JSON.parse(record.row) as { request_identifier: string })
            .request_identifier,
          archiveRef: payload.ref,
          archivePath: record.archivePath,
          durablePath: durableSourcePath(root, record),
        });
      },
    },
  });
  t.after(() => runtime.close());

  const sourceWorker = handlersOf(runtime.definitions, "SourceWorker");
  const workerCtx = fakeCtx("sacramento~permits");
  const advance = (plan: CountyPlan) =>
    sourceWorker.advance(workerCtx, { c, plan, sourceId: "permits" });
  const planA = makePlan(SHARED_PREFIX_A);
  const planB = makePlan(SHARED_PREFIX_B);

  // 1. Complete recent window (2026-12-15) and backfill (2026-12-01) under pin A.
  await advance(planA);
  await advance(planA);
  const aDeliveries = deliveries.filter((d) => d.pin === SHARED_PREFIX_A);
  assert.deepEqual(
    aDeliveries.map((d) => d.id),
    ["A:2026-12-15:recent", "A:2026-12-01:1", "A:2026-12-01:2"],
  );
  const aCallsAfterComplete = cliCalls.length;
  // Re-running completed pin A performs zero CLI calls.
  await advance(planA);
  assert.equal(cliCalls.length, aCallsAfterComplete);

  // 2. Repin to pin B (sharing 12-char prefix): must NOT skip recent or backfill,
  // and must re-run `prepare list` fresh under B (never reusing A's rows.jsonl or .completed receipts).
  await advance(planB); // recent 2026-12-15
  await advance(planB); // backfill 2026-12-01: rec 1 fails, rec 2 succeeds

  assert.deepEqual(
    deliveries.filter((d) => d.pin === SHARED_PREFIX_B).map((d) => d.id),
    ["B:2026-12-15:recent", "B:2026-12-01:2"],
  );
  // Before retry backoff elapses, pin B waits without calling CLI.
  const callsBeforeWait = cliCalls.length;
  await advance(planB);
  assert.equal(cliCalls.length, callsBeforeWait);
  assert.equal(
    ((await sourceWorker.status(workerCtx)) as { error?: string }).error,
    "Waiting to retry failed preparation",
  );

  // After retry backoff, same-pin retry reuses B's cached list (no new list call),
  // retries ONLY failed record 1, and does NOT re-deliver record 2.
  const bListCallsBeforeRetry = cliCalls.filter(
    (x) => x.op === "list" && x.ref === SHARED_PREFIX_B,
  ).length;
  workerCtx.tick(61000);
  await advance(planB);
  assert.equal(
    cliCalls.filter((x) => x.op === "list" && x.ref === SHARED_PREFIX_B).length,
    bListCallsBeforeRetry,
  );
  assert.deepEqual(
    deliveries.filter((d) => d.pin === SHARED_PREFIX_B).map((d) => d.id),
    ["B:2026-12-15:recent", "B:2026-12-01:2", "B:2026-12-01:1"],
  );
  for (const d of deliveries) assert.equal(d.archiveRef, d.pin);

  // Re-running completed pin B performs zero CLI calls.
  const callsAfterBDone = cliCalls.length;
  await advance(planB);
  assert.equal(cliCalls.length, callsAfterBDone);

  // Switching back to pin A preserves A's completed state and evidence without re-fetching.
  await advance(planA);
  assert.equal(cliCalls.length, callsAfterBDone);
  assert.equal(
    ((await sourceWorker.status(workerCtx)) as { configCommit?: string })
      .configCommit,
    SHARED_PREFIX_A,
  );
  for (const d of aDeliveries) {
    assert.equal(existsSync(d.archivePath), false);
    assert.equal(existsSync(d.durablePath), true);
    assert.equal(
      (JSON.parse(await readFile(d.durablePath, "utf8")) as { ref: string })
        .ref,
      SHARED_PREFIX_A,
    );
  }
});

test("bulk mode isolates full 40-char revisions sharing a 12-char prefix, retries failed pins, and preserves earlier evidence", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "shared-repin-bulk-"));
  t.after(() => rm(root, { recursive: true, force: true }));

  const cfg = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root },
      counties: {
        franklin: {
          enabled: true,
          owner: "studio",
          state: "OH",
          hosts: ["auditor.franklin.example.org"],
          dataGroups: ["County"],
          retryMs: 60000,
        },
      },
    }),
  );
  const c = { ...cfg.counties.franklin, county: "franklin" };
  await mkdir(join(root, "progress", "owners"), { recursive: true });
  await writeFile(
    join(root, "progress", "owners", "franklin.json"),
    JSON.stringify({ nodeId: "studio", generation: 1 }),
  );
  const makePlan = (configCommit: string): CountyPlan => ({
    version: 1,
    configCommit,
    state: "OH",
    county: "franklin",
    scriptCounty: "franklin",
    fips: "39049",
    dataGroups: ["County"],
    sources: {
      county_roll: { mode: "bulk", host: "auditor.franklin.example.org" },
    },
    datasets: {
      parcels: { sources: ["county_roll"], assemble: "split_parcels" },
    },
    transforms: { county: { dataset: "parcels" } },
    publications: { County: ["county"] },
  });

  let failFirstB = true;
  const fetches: string[] = [];
  const deliveries: {
    pin: string;
    runId: string;
    archiveRef: string;
    archivePath: string;
    durablePath: string;
  }[] = [];
  const cli: Cli = async (args, _timeout, env) => {
    const flag = (k: string) => args[args.indexOf(k) + 1];
    const ref = env?.ELEPHANT_CLI_CONFIGURATIONS_REF ?? "";
    fetches.push(ref);
    if (ref === SHARED_PREFIX_B && failFirstB) {
      failFirstB = false;
      return { ok: false, report: { error: "bulk download interrupted" } };
    }
    await writeFile(flag("--output-zip"), JSON.stringify({ ref }));
    return { ok: true, report: { command: "prepare", operation: "fetch" } };
  };

  const runtime = services(cfg, "http://127.0.0.1:1", async () => cfg, {
    root,
    resolve: async () => ({ cli, version: "2.11.0-local" }),
    gate: openGate,
    sink: {
      onRecordPrepared: async (record) => {
        const payload = JSON.parse(
          await readFile(record.archivePath, "utf8"),
        ) as { ref: string };
        deliveries.push({
          pin: record.plan.configCommit,
          runId: record.runId,
          archiveRef: payload.ref,
          archivePath: record.archivePath,
          durablePath: durableSourcePath(root, record),
        });
      },
    },
  });
  t.after(() => runtime.close());

  const sourceWorker = handlersOf(runtime.definitions, "SourceWorker");
  const workerCtx = fakeCtx("franklin~county_roll");
  const advance = (plan: CountyPlan) =>
    sourceWorker.advance(workerCtx, { c, plan, sourceId: "county_roll" });
  const planA = makePlan(SHARED_PREFIX_A);
  const planB = makePlan(SHARED_PREFIX_B);

  // Complete bulk acquisition under pin A.
  await advance(planA);
  // Re-running same pin A does zero extra fetches.
  await advance(planA);
  assert.deepEqual(fetches, [SHARED_PREFIX_A]);
  assert.equal(deliveries.length, 1);
  assert.equal(deliveries[0].pin, SHARED_PREFIX_A);
  assert.equal(deliveries[0].archiveRef, SHARED_PREFIX_A);
  assert.equal(deliveries[0].runId, "bulk-" + SHARED_PREFIX_A);

  // Repin to pin B (same first 12 hex chars): attempt 1 fails, waits for backoff, then succeeds.
  await advance(planB);
  assert.equal(deliveries.length, 1);
  // Before retry backoff elapses, no retry attempt happens.
  await advance(planB);
  assert.deepEqual(fetches, [SHARED_PREFIX_A, SHARED_PREFIX_B]);

  workerCtx.tick(61000);
  await advance(planB);
  assert.equal(deliveries.length, 2);
  assert.equal(deliveries[1].pin, SHARED_PREFIX_B);
  assert.equal(deliveries[1].archiveRef, SHARED_PREFIX_B);
  assert.equal(deliveries[1].runId, "bulk-" + SHARED_PREFIX_B);
  assert.notEqual(deliveries[0].runId, deliveries[1].runId);
  assert.notEqual(deliveries[0].archivePath, deliveries[1].archivePath);

  // Re-running completed pin B does zero extra fetches.
  await advance(planB);
  assert.deepEqual(fetches, [
    SHARED_PREFIX_A,
    SHARED_PREFIX_B,
    SHARED_PREFIX_B,
  ]);

  // Earlier pin A durable archive remains intact while its local staging copy was reclaimed.
  assert.equal(existsSync(deliveries[0].archivePath), false);
  assert.equal(existsSync(deliveries[0].durablePath), true);
  assert.deepEqual(
    JSON.parse(await readFile(deliveries[0].durablePath, "utf8")),
    { ref: SHARED_PREFIX_A },
  );
});

const restateBinary = process.env.RESTATE_SERVER;
test(
  "plans, pins, paces, and executes shared-input source workers end-to-end through real Restate",
  { skip: !restateBinary, timeout: 60000 },
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), "restate-plan-"));
    const port = await freePorts();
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
    let app: Awaited<ReturnType<typeof start>> | undefined;
    t.after(async () => {
      await app?.close();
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
          .then((r) => r.ok)
          .catch(() => false)
      )
        break;
      await wait(100);
    }

    const listPath = join(root, "pinal.csv");
    await writeFile(listPath, "parcel_id\n00101\n00102\n");
    const logPath = join(root, "restate-cli.jsonl");
    const fakeCliPath = join(root, "fake-cli.mjs");
    await writeFile(
      fakeCliPath,
      `#!/usr/bin/env node
import { appendFileSync, readFileSync, writeFileSync } from "node:fs";
const args = process.argv.slice(2);
if (args[0] === "--version") {
  process.stdout.write("elephant-cli 2.11.0\\n");
  process.exit(0);
}
const flag = (k) => args[args.indexOf(k) + 1];
appendFileSync(${JSON.stringify(logPath)}, JSON.stringify({
  args,
  ref: process.env.ELEPHANT_CLI_CONFIGURATIONS_REF ?? null,
}) + "\\n");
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
      publications: {
        County: ["county"],
        Tax: ["tax"],
        "Sales History": ["sales_history"],
      },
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
      publications: {
        "Property Improvement": ["permits_s1", "permits_s5"],
      },
    }));
    process.exit(0);
  }
}
if (args[1] === "prepare" && args[2] === "list") {
  const source = flag("--source");
  if (source === "permits_services1") {
    process.stdout.write(JSON.stringify({ command: "prepare", operation: "list", error: "upstream 503" }));
    process.exit(2);
  }
  writeFileSync(flag("--output-jsonl"), JSON.stringify({ request_identifier: source + ":rec-1" }) + "\\n");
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
                list: listPath,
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
        },
      }),
    );

    const beforeRef = process.env.ELEPHANT_CLI_CONFIGURATIONS_REF;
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

    // Wait until pinal assessor finishes both CSV records AND sacramento permits_services5
    // finishes despite permits_services1 failing!
    let pinalStatus: { prepared?: number; configCommit?: string } | null = null;
    let s5Status: { prepared?: number; configCommit?: string } | null = null;
    for (let i = 0; i < 150; i++) {
      pinalStatus = await fetch(ingress + "/SourceWorker/pinal~assessor/status")
        .then((r) => (r.ok ? r.json() : null))
        .catch(() => null);
      s5Status = await fetch(
        ingress + "/SourceWorker/sacramento~permits_services5/status",
      )
        .then((r) => (r.ok ? r.json() : null))
        .catch(() => null);
      if (pinalStatus?.prepared === 2 && s5Status?.prepared === 1) break;
      await wait(100);
    }

    assert.equal(pinalStatus?.prepared, 2);
    assert.equal(pinalStatus?.configCommit, COMMIT_A);
    assert.equal(s5Status?.prepared, 1);
    assert.equal(s5Status?.configCommit, COMMIT_B);

    // Pinned plans survive multiple reconcile ticks without re-invoking prepare --plan.
    const pinnedPinal = (await fetch(ingress + "/HarvestFleet/testnode/plan", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify("pinal"),
    }).then((r) => r.json())) as CountyPlan;
    assert.equal(pinnedPinal.configCommit, COMMIT_A);

    const invocations = (await readFile(logPath, "utf8"))
      .trim()
      .split("\n")
      .map(
        (line) => JSON.parse(line) as { args: string[]; ref: string | null },
      );
    const pinalPlanCalls = invocations.filter(
      (x) => x.args[2] === "--plan" && x.args.includes("pinal"),
    );
    const sacPlanCalls = invocations.filter(
      (x) => x.args[2] === "--plan" && x.args.includes("sacramento"),
    );
    assert.equal(pinalPlanCalls.length, 1);
    assert.equal(sacPlanCalls.length, 1);

    // Every subsequent CLI call received its county's exact pinned commit via per-process env.
    for (const inv of invocations.filter((x) => x.args[2] !== "--plan")) {
      const county = inv.args[inv.args.indexOf("--county") + 1];
      assert.equal(inv.ref, county === "pinal" ? COMMIT_A : COMMIT_B);
    }
    assert.equal(process.env.ELEPHANT_CLI_CONFIGURATIONS_REF, beforeRef);

    // Real SitePacer instances were hit per source.
    const pinalPacer = (await fetch(
      ingress + "/SitePacer/pinal~assessor/status",
    ).then((r) => r.json())) as { count: number };
    const s5Pacer = (await fetch(
      ingress + "/SitePacer/sacramento~permits_services5/status",
    ).then((r) => r.json())) as { count: number };
    assert.equal(pinalPacer.count, 2);
    assert.equal(s5Pacer.count, 2); // 1 list + 1 fetch
  },
);
