import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { test, type TestContext } from "node:test";
import { setTimeout as wait } from "node:timers/promises";
import { readConfig } from "../src/config.ts";
import { openCountyDb } from "../src/county-db.ts";
import { records, requests, sources, steps } from "../src/county-schema.ts";
import { start } from "../src/main.ts";
import type { Cli } from "../src/mortgage-publish.ts";
import type { ServiceOptions } from "../src/services.ts";
import {
  appliedSettings,
  changeCounties,
  crash,
  handleFakeFetch,
  markCountyMigrated,
  openGate,
  pinalPlanReport,
  startRestate,
} from "./shared-input-harness.ts";

const binary = process.env.RESTATE_SERVER;
const live = { skip: !binary, timeout: 90_000 };
const FIPS = "04021";
const plenty = async () => 500e9;

/** Restate, a migrated county and a list of parcels for each source to fetch. */
async function setup(
  t: TestContext,
  count: number,
  source: Record<string, unknown>,
  sourceIds = ["assessor"],
) {
  const root = await mkdtemp(join(tmpdir(), "fetch-live-"));
  const restate = await startRestate(t, binary!, root);
  const ids = Array.from({ length: count }, (_, i) => String(i + 1));
  const list = join(root, "parcels.csv");
  await writeFile(list, ["parcel_id", ...ids, ""].join("\n"));
  const config = join(root, "config.yaml");
  const text = JSON.stringify({
    nodeId: "studio",
    storage: { provider: "filesystem", root },
    counties: {
      pinal: {
        enabled: true,
        owner: "studio",
        state: "AZ",
        hosts: ["assessor.pinal.example.org"],
        dataGroups: ["County"],
        retryMs: 3000,
        sources: Object.fromEntries(
          sourceIds.map((id) => [id, { list, ...source }]),
        ),
      },
    },
  });
  await writeFile(config, text);
  markCountyMigrated(root, "pinal", readConfig(text));

  const db = openCountyDb(root, FIPS);
  t.after(() => db.$client.close());
  const settings = {
    config,
    admin: restate.admin,
    ingress: restate.ingress,
    port: restate.port + 3,
    interval: 200,
  };
  return {
    root,
    ids,
    db,
    settings,
    async startNode(cli: Cli, options: ServiceOptions = {}) {
      const node = await start({
        ...settings,
        serviceOptions: {
          root,
          resolve: async () => ({ cli, version: "test" }),
          diskProbe: plenty,
          ...options,
        },
      });
      t.after(() => node.close());
    },
    progress: () => db.select().from(sources).get()?.progress,
    async finished() {
      const done = () =>
        db
          .select()
          .from(sources)
          .all()
          .filter((s) => s.progress.listDone);
      while (done().length < sourceIds.length) await wait(50);
      const saved = db.select().from(records).all();
      for (const id of sourceIds)
        assert.deepEqual(
          saved
            .filter((s) => s.sourceId === id)
            .map((s) => (JSON.parse(s.row!) as { parcel_id: string }).parcel_id)
            .sort((a, b) => +a - +b),
          ids,
        );
      assert.equal(
        db.select().from(steps).all().length,
        count * sourceIds.length,
      );
      assert.equal(db.select().from(requests).all().length, 0);
    },
  };
}

/** A CLI that plans Pinal and fetches with `work`, given parcel and source. */
const fakeCli =
  (
    work: (parcel: string, sourceId: string) => ReturnType<Cli>,
    plan = pinalPlanReport(),
  ): Cli =>
  async (args) => {
    if (args.includes("--plan")) return { ok: true, report: plan };
    // These tests are about fetching.
    if (args[0] !== "prepare") return crash("no transforms here");
    let parcel = "";
    let sourceId = "";
    await handleFakeFetch(args, (row, source) => {
      sourceId = source;
      parcel = (JSON.parse(row) as { parcel_id: string }).parcel_id;
      return "zip:" + row;
    });
    return work(parcel, sourceId);
  };

test(
  "on real Restate, as many fetches overlap as pacing allows and never more",
  live,
  async (t) => {
    const n = await setup(t, 30, {
      batchSize: 12,
      pacing: { minGapMs: 100, concurrency: 4 },
    });
    let running = 0;
    let most = 0;
    const fetched: string[] = [];
    await n.startNode(
      fakeCli(async (parcel) => {
        fetched.push(parcel);
        most = Math.max(most, ++running);
        await wait(600);
        running--;
        return { ok: true, report: {} };
      }),
    );
    await n.finished();
    assert.equal(most, 4);
    assert.equal(fetched.length, 30);
    assert.equal(n.progress()?.prepared, 30);
  },
);

test(
  "on real Restate, two sources of one site share its slots",
  live,
  async (t) => {
    const n = await setup(
      t,
      16,
      { site: "portal", pacing: { minGapMs: 0, concurrency: 2 } },
      ["assessor", "permits"],
    );
    const plan = pinalPlanReport();
    Object.assign(plan.sources, { permits: plan.sources.assessor });
    Object.assign(plan.datasets, { permits: { sources: ["permits"] } });
    plan.transforms.permits = { dataset: "permits" };
    plan.publications.County.push("permits");
    let running = 0;
    let most = 0;
    const fetched: string[] = [];
    await n.startNode(
      fakeCli(async (_, sourceId) => {
        fetched.push(sourceId);
        most = Math.max(most, ++running);
        await wait(200);
        running--;
        return { ok: true, report: {} };
      }, plan),
    );
    await n.finished();
    assert.equal(most, 2);
    assert.equal(fetched.length, 32);
    // Neither waits for the other to finish.
    const early = fetched.slice(0, 16);
    for (const id of ["assessor", "permits"])
      assert.ok(early.filter((f) => f === id).length >= 4, early.join());
  },
);

test(
  "on real Restate, slots a crashed node left taken only delay the source",
  live,
  async (t) => {
    const n = await setup(t, 4, {
      site: "portal",
      pacing: { minGapMs: 0, concurrency: 2 },
    });
    const { config, admin, ingress } = n.settings;
    const { counties } = await appliedSettings(config);
    // Off until the slots are taken, or the source would be faster.
    await writeFile(
      config,
      (await readFile(config, "utf8")).replace(
        '"enabled":true',
        '"enabled":false',
      ),
    );
    const starts: number[] = [];
    await n.startNode(
      fakeCli(async () => {
        starts.push(Date.now());
        return { ok: true, report: {} };
      }),
    );
    const until = Date.now() + 6000;
    const day = Math.floor(Date.now() / 86400000);
    const site = { leases: { a: until, b: until }, next: 0, day, count: 2 };
    const seeded = await fetch(admin + "/services/SitePacer/state", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        object_key: "portal",
        new_state: { site: [...Buffer.from(JSON.stringify(site))] },
      }),
    });
    assert.ok(seeded.ok);
    const status = async () =>
      (await fetch(ingress + "/SitePacer/portal/status")).text();
    while (!(await status()).includes("leases")) await wait(20);
    await changeCounties(n.settings, counties);

    while (!n.progress()?.list) await wait(20);
    assert.ok(
      Date.now() < until,
      "the slots expired before the source started",
    );
    while (Date.now() < until) {
      assert.equal(n.progress()?.blockedUntil, undefined);
      await wait(100);
    }
    const waiting = n.db.select().from(requests).all();
    assert.ok(waiting.every((row) => !row.attempts && !row.lastError));
    await n.finished();
    assert.ok(starts.every((at) => at >= until));
  },
);

test("on real Restate, a rate limit stops new fetches", live, async (t) => {
  const n = await setup(t, 16, { pacing: { minGapMs: 100, concurrency: 4 } });
  const fetched: string[] = [];
  await n.startNode(
    fakeCli(async (parcel) => {
      fetched.push(parcel);
      if (parcel === "5")
        return { ok: false, report: { error_kind: "rate_limited" } };
      await wait(300);
      return { ok: true, report: {} };
    }),
    // The real pacer would hold the site for 15 minutes.
    { gate: openGate },
  );
  while (!n.progress()?.blockedUntil) await wait(20);
  const before = fetched.length;
  assert.ok(before <= 8, `${before} started`);
  assert.equal(n.db.select().from(records).all().length, before - 1);
  await wait(1000);
  assert.equal(fetched.length, before);
  const left = n.db.select().from(requests).all();
  assert.equal(left.length, 16 - (before - 1));
  assert.ok(left.every((row) => !row.attempts));
});

test(
  "on real Restate, killing the node in mid-run loses nothing and repeats no stored fetch",
  live,
  async (t) => {
    const n = await setup(t, 40, { pacing: { minGapMs: 100, concurrency: 4 } });
    const log = join(n.root, "fetches.log");
    await writeFile(log, "");
    const script = join(n.root, "node.mjs");
    await writeFile(
      script,
      `import { appendFileSync, readFileSync, writeFileSync } from "node:fs";
import { setTimeout as wait } from "node:timers/promises";
import { start } from ${JSON.stringify(resolve("src/main.ts"))};
const cli = async (args) => {
  if (args.includes("--plan")) return { ok: true, report: ${JSON.stringify(pinalPlanReport())} };
  if (args[0] !== "prepare") return { ok: false, report: { error: "no transforms here" } };
  const row = readFileSync(args[args.indexOf("--input") + 1], "utf8");
  appendFileSync(${JSON.stringify(log)}, JSON.parse(row).parcel_id + "\\n");
  await wait(200);
  writeFileSync(args[args.indexOf("--output-zip") + 1], "zip:" + row);
  return { ok: true, report: {} };
};
await start({
  ...${JSON.stringify(n.settings)},
  serviceOptions: {
    root: ${JSON.stringify(n.root)},
    resolve: async () => ({ cli, version: "test" }),
    diskProbe: async () => 500e9,
    gate: () => ({ acquire: async () => "permit", release: async () => {}, challenge: async () => {} }),
  },
});
`,
    );
    // Without the count of transform runs, which goes on meanwhile.
    const saved = () =>
      n.db
        .select()
        .from(records)
        .all()
        .map(({ runs: _runs, ...record }) => record);
    const fetched = async () =>
      (await readFile(log, "utf8")).split("\n").filter(Boolean);

    const startNode = () => {
      const node = fork(script);
      t.after(() => node.kill("SIGKILL"));
      return node;
    };
    const first = startNode();
    while (saved().length < 10) await wait(5);
    first.kill("SIGKILL");
    await once(first, "exit");
    const kept = saved();
    assert.ok(kept.length < 40);

    startNode();
    await n.finished();
    const all = await fetched();
    // Only what was still downloading when the node died is asked for again.
    assert.ok(all.length <= 44, `${all.length} fetches`);
    for (const { row } of kept) {
      const { parcel_id } = JSON.parse(row!) as { parcel_id: string };
      assert.equal(all.filter((id) => id === parcel_id).length, 1);
    }
    assert.deepEqual(saved().slice(0, kept.length), kept);
  },
);
