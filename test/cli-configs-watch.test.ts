import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
  cliConfigAutoEnabled,
  createCliConfigsWatcher,
  type CliConfigsWatcher,
} from "../src/cli-configs-watch.ts";
import { readConfig, type SharedInputCountyConfig } from "../src/config.ts";
import { openCountyDb } from "../src/county-db.ts";
import { county as countyTable, records, steps } from "../src/county-schema.ts";
import { services } from "../src/services.ts";
import { ownerKey, ownerMarker } from "../src/shared-publisher.ts";
import { createArchive } from "../src/archive.ts";
import {
  COMMIT_A,
  COMMIT_B,
  COMMIT_C,
  createRuntimeHarness,
  openGate,
  openMigratedCounty,
  pinalPlan,
  planReport,
  seedRecords,
  type ServiceDef,
} from "./shared-input-harness.ts";

const TREE_1 = "1".repeat(40);
const TREE_2 = "2".repeat(40);
const TREE_3 = "3".repeat(40);

test("cliConfigAutoEnabled defaults on and respects opt-out and env pins", () => {
  assert.equal(cliConfigAutoEnabled(undefined, {}), true);
  assert.equal(cliConfigAutoEnabled(true, {}), true);
  assert.equal(cliConfigAutoEnabled(false, {}), false);
  assert.equal(
    cliConfigAutoEnabled(true, { ELEPHANT_CLI_CONFIGURATIONS_REF: COMMIT_A }),
    false,
  );
  assert.equal(
    cliConfigAutoEnabled(true, { ELEPHANT_CLI_CONFIGURATIONS: "/tmp/local" }),
    false,
  );
});

test("createCliConfigsWatcher caches ETag 304, state trees, and manifest checks", async () => {
  let clock = 1_000_000;
  let headSha = COMMIT_A;
  let etag = '"v1"';
  let pinalTree = TREE_1;
  let hasManifest = false;
  const calls: string[] = [];

  const send: typeof fetch = async (input, init) => {
    const url = String(input);
    calls.push(url);
    const reqHeaders = new Headers(init?.headers);
    if (url.endsWith("/commits/main")) {
      if (reqHeaders.get("if-none-match") === etag) {
        return new Response(null, { status: 304 });
      }
      return new Response(JSON.stringify({ sha: headSha }), {
        status: 200,
        headers: { etag, "content-type": "application/json" },
      });
    }
    if (
      url.includes(`/git/trees/${encodeURIComponent(`${COMMIT_A}:states/AZ`)}`)
    ) {
      return new Response(
        JSON.stringify({
          tree: [{ path: "Pinal", type: "tree", sha: TREE_1 }],
        }),
        { status: 200, headers: { "content-type": "application/json" } },
      );
    }
    if (
      url.includes(`/git/trees/${encodeURIComponent(`${COMMIT_B}:states/AZ`)}`)
    ) {
      return new Response(
        JSON.stringify({
          tree: [{ path: "Pinal", type: "tree", sha: pinalTree }],
        }),
        { status: 200, headers: { "content-type": "application/json" } },
      );
    }
    if (url.endsWith(`/git/trees/${TREE_1}`)) {
      return new Response(
        JSON.stringify({
          tree: [{ path: "County", type: "tree", sha: TREE_3 }],
        }),
        { status: 200, headers: { "content-type": "application/json" } },
      );
    }
    if (url.endsWith(`/git/trees/${TREE_2}`)) {
      return new Response(
        JSON.stringify({
          tree: hasManifest
            ? [{ path: "manifest.yaml", type: "blob", sha: TREE_3 }]
            : [],
        }),
        { status: 200, headers: { "content-type": "application/json" } },
      );
    }
    return new Response(null, { status: 404 });
  };

  const watcher = createCliConfigsWatcher({
    checkIntervalMs: 1000,
    send,
    now: () => clock,
  });

  const first = await watcher.countyTree("AZ", "Pinal");
  assert.deepEqual(first, { headSha: COMMIT_A, countyTreeSha: TREE_1 });
  assert.equal(await watcher.hasManifest(TREE_1), false);
  // Cached within checkIntervalMs: zero extra network calls.
  const callCountAfterFirst = calls.length;
  assert.deepEqual(await watcher.countyTree("AZ", "pinal"), first);
  assert.equal(await watcher.hasManifest(TREE_1), false);
  assert.equal(calls.length, callCountAfterFirst);

  // Advance clock without changing repo: 304 keeps headSha with 1 call.
  clock += 2000;
  assert.deepEqual(await watcher.countyTree("AZ", "Pinal"), first);
  assert.equal(calls.length, callCountAfterFirst + 1);

  // Advance repo head + county tree with manifest.yaml.
  headSha = COMMIT_B;
  etag = '"v2"';
  pinalTree = TREE_2;
  hasManifest = true;
  clock += 2000;
  const second = await watcher.countyTree("AZ", "Pinal");
  assert.deepEqual(second, { headSha: COMMIT_B, countyTreeSha: TREE_2 });
  assert.equal(await watcher.hasManifest(TREE_2), true);
  // Historical commit tree lookup works too.
  assert.equal(
    await watcher.countyTreeAtCommit(COMMIT_A, "AZ", "Pinal"),
    TREE_1,
  );
});

test("HarvestFleet auto-pulls cli-configurations only when county tree changes, drains safely, and ignores invalid updates", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "cli-cfg-refresh-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const root = join(dir, "data");
  const storageRoot = join(dir, "archive");
  const listPath = join(dir, "pinal.csv");
  await writeFile(listPath, "parcel_id\n100-01-001\n");

  const cfg = readConfig(`nodeId: studio
heartbeat: false
storage:
  provider: filesystem
  root: ${storageRoot}
counties:
  pinal:
    enabled: true
    owner: studio
    state: AZ
    hosts: [assessor.pinal.example.org]
    dataGroups: [County]
    sources:
      assessor:
        list: ${listPath}
        pacing: { minGapMs: 100, concurrency: 1 }
    publish:
      enabled: true
      dryRun: true
      atlasRepo: elephant-xyz/atlas
`);
  const pinal = cfg.counties.pinal as SharedInputCountyConfig;
  const archive = createArchive(cfg.storage);
  await archive.put(ownerKey("pinal"), ownerMarker(pinal));
  const initialPlan = pinalPlan(COMMIT_A);
  initialPlan.dataGroups = ["County"];
  initialPlan.publications = { County: ["county"] };
  initialPlan.transforms = { county: { dataset: "parcel_detail" } };
  const initDb = openMigratedCounty(t, root, initialPlan);
  await seedRecords(storageRoot, initDb, initialPlan, ["100-01-001"]);

  let latestHead = COMMIT_A;
  let latestTree = TREE_1;
  const planCalls: (string | undefined)[] = [];
  let badHostOnCommitC = false;

  const watcher: CliConfigsWatcher = {
    async countyTree() {
      return { headSha: latestHead, countyTreeSha: latestTree };
    },
    async countyTreeAtCommit(commit) {
      if (commit === COMMIT_A) return TREE_1;
      if (commit === COMMIT_B) return TREE_2;
      return TREE_3;
    },
    async hasManifest() {
      return true;
    },
  };

  const rt = services(cfg, "http://127.0.0.1:18080", async () => cfg, {
    root,
    gate: openGate,
    cliConfigsWatcher: watcher,
    resolve: async () => ({
      version: "2.12.0",
      cli: async (args, _timeout, env) => {
        if (args.includes("--plan")) {
          const ref = env?.ELEPHANT_CLI_CONFIGURATIONS_REF;
          planCalls.push(ref);
          const commit = ref ?? COMMIT_A;
          const plan = pinalPlan(commit);
          if (commit === COMMIT_C && badHostOnCommitC) {
            plan.sources.assessor.host = "unconsented.example.org";
          }
          // Restrict to County only as configured.
          plan.dataGroups = ["County"];
          plan.publications = { County: ["county"] };
          plan.transforms = { county: { dataset: "parcel_detail" } };
          return { ok: true, report: planReport(plan) };
        }
        return { ok: true, report: {} };
      },
    }),
  });
  t.after(() => rt.close());

  const h = createRuntimeHarness(rt.definitions as unknown as ServiceDef[]);

  // Initial reconcile pins COMMIT_A.
  await h.invoke("HarvestFleet", "studio", "reconcile");
  let pinned = (await h.invoke(
    "HarvestFleet",
    "studio",
    "pinnedPlan",
    "pinal",
  )) as {
    plan: { configCommit: string };
  };
  assert.equal(pinned.plan.configCommit, COMMIT_A);
  assert.equal(planCalls.length, 1);

  // Clear source busy so we can test unrelated commit cleanly.
  await h.invoke("HarvestFleet", "studio", "sourceDone", {
    name: "pinal",
    sourceId: "assessor",
    again: false,
  });

  // Unrelated repo commit (headSha changed to COMMIT_B, but county tree still TREE_1):
  // must NOT call planCounty or switch commits! Advance clock so SourceWorker is dispatched
  // and busy when the real county tree update arrives next.
  h.advanceClock(61_000);
  latestHead = COMMIT_B;
  latestTree = TREE_1;
  await h.invoke("HarvestFleet", "studio", "reconcile");
  assert.equal(planCalls.length, 1);
  pinned = (await h.invoke(
    "HarvestFleet",
    "studio",
    "pinnedPlan",
    "pinal",
  )) as {
    plan: { configCommit: string };
  };
  assert.equal(pinned.plan.configCommit, COMMIT_A);

  // Now the county's own tree changes (TREE_2) while a SourceWorker is busy:
  // fleet must drain first before adopting COMMIT_B.
  latestHead = COMMIT_B;
  latestTree = TREE_2;
  await h.invoke("HarvestFleet", "studio", "reconcile");
  assert.equal(planCalls.length, 2);
  assert.equal(planCalls[1], COMMIT_B);
  const statusDraining = (await h.invoke(
    "HarvestFleet",
    "studio",
    "status",
  )) as {
    counties: Record<string, string>;
  };
  assert.equal(statusDraining.counties.pinal, "draining");

  // Once SourceWorker finishes, next reconcile runs switchConfig and adopts COMMIT_B.
  await h.invoke("HarvestFleet", "studio", "sourceDone", {
    name: "pinal",
    sourceId: "assessor",
    again: false,
  });
  await h.invoke("HarvestFleet", "studio", "reconcile");
  pinned = (await h.invoke(
    "HarvestFleet",
    "studio",
    "pinnedPlan",
    "pinal",
  )) as {
    plan: { configCommit: string };
  };
  assert.equal(pinned.plan.configCommit, COMMIT_B);

  // Verify SQLite progress moved to COMMIT_B without losing records.
  {
    const db = openCountyDb(root, "04021");
    assert.equal(db.select().from(countyTable).get()?.configCommit, COMMIT_B);
    assert.equal(db.select().from(records).all()[0]?.configCommit, COMMIT_B);
    assert.equal(db.select().from(steps).all()[0]?.configCommit, COMMIT_B);
    db.$client.close();
  }

  // Now a broken commit (COMMIT_C with unconsented host) lands:
  // fleet must reject it, stay on COMMIT_B, and not re-probe the same treeSha!
  await h.invoke("HarvestFleet", "studio", "sourceDone", {
    name: "pinal",
    sourceId: "assessor",
    again: false,
  });
  latestHead = COMMIT_C;
  latestTree = TREE_3;
  badHostOnCommitC = true;
  await h.invoke("HarvestFleet", "studio", "reconcile");
  assert.equal(planCalls.length, 3);
  pinned = (await h.invoke(
    "HarvestFleet",
    "studio",
    "pinnedPlan",
    "pinal",
  )) as {
    plan: { configCommit: string };
  };
  assert.equal(pinned.plan.configCommit, COMMIT_B);

  // Reconciling again with the same rejected TREE_3 does not re-call planCounty.
  await h.invoke("HarvestFleet", "studio", "sourceDone", {
    name: "pinal",
    sourceId: "assessor",
    again: false,
  });
  await h.invoke("HarvestFleet", "studio", "reconcile");
  assert.equal(planCalls.length, 3);
});

test("HarvestFleet skips cli-configurations auto-refresh when cliConfigurations: false", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "cli-cfg-optout-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const root = join(dir, "data");
  const storageRoot = join(dir, "archive");
  const listPath = join(dir, "pinal.csv");
  await writeFile(listPath, "parcel_id\n100-01-001\n");

  const cfg = readConfig(`cliConfigurations: false
nodeId: studio
heartbeat: false
storage:
  provider: filesystem
  root: ${storageRoot}
counties:
  pinal:
    enabled: true
    owner: studio
    state: AZ
    hosts: [assessor.pinal.example.org]
    dataGroups: [County]
    sources:
      assessor:
        list: ${listPath}
        pacing: { minGapMs: 100, concurrency: 1 }
`);
  const pinal = cfg.counties.pinal as SharedInputCountyConfig;
  await createArchive(cfg.storage).put(ownerKey("pinal"), ownerMarker(pinal));
  const initialPlan = pinalPlan(COMMIT_A);
  initialPlan.dataGroups = ["County"];
  initialPlan.publications = { County: ["county"] };
  initialPlan.transforms = { county: { dataset: "parcel_detail" } };
  openMigratedCounty(t, root, initialPlan);

  let watcherCalled = 0;
  const watcher: CliConfigsWatcher = {
    async countyTree() {
      watcherCalled++;
      return { headSha: COMMIT_B, countyTreeSha: TREE_2 };
    },
    async countyTreeAtCommit() {
      return TREE_1;
    },
    async hasManifest() {
      return true;
    },
  };

  const rt = services(cfg, "http://127.0.0.1:18080", async () => cfg, {
    root,
    gate: openGate,
    cliConfigsWatcher: watcher,
    resolve: async () => ({
      version: "2.12.0",
      cli: async (args) => {
        if (args.includes("--plan")) {
          const plan = pinalPlan(COMMIT_A);
          plan.dataGroups = ["County"];
          plan.publications = { County: ["county"] };
          plan.transforms = { county: { dataset: "parcel_detail" } };
          return { ok: true, report: planReport(plan) };
        }
        return { ok: true, report: {} };
      },
    }),
  });
  t.after(() => rt.close());

  const h = createRuntimeHarness(rt.definitions as unknown as ServiceDef[]);
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await h.invoke("HarvestFleet", "studio", "sourceDone", {
    name: "pinal",
    sourceId: "assessor",
    again: false,
  });
  await h.invoke("HarvestFleet", "studio", "reconcile");
  assert.equal(watcherCalled, 0);
});
