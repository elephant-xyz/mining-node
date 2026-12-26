import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { once } from "node:events";
import { existsSync } from "node:fs";
import { mkdtemp, readFile, writeFile } from "node:fs/promises";
import { createServer } from "node:http2";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { test, type TestContext } from "node:test";
import { setTimeout as wait } from "node:timers/promises";
import * as r from "@restatedev/restate-sdk";
import { readConfig } from "../src/config.ts";
import { countyCommand } from "../src/county-cli.ts";
import { openCountyDb } from "../src/county-db.ts";
import { records, requests, sources, steps } from "../src/county-schema.ts";
import { start } from "../src/main.ts";
import type { Cli } from "../src/mortgage-publish.ts";
import type { ServiceOptions } from "../src/services.ts";
import { platformCheckId, platformFeed } from "../src/updates.ts";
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
    /** How many calls of a handler Restate knows, of all or of some states. */
    async calls(handler: string, ...states: string[]) {
      const among = states.length
        ? ` AND status IN ('${states.join("', '")}')`
        : "";
      const query = `SELECT id FROM sys_invocation WHERE target = '${handler}'${among}`;
      const ask = () =>
        fetch(restate.admin + "/query", {
          method: "POST",
          headers: {
            "content-type": "application/json",
            accept: "application/json",
          },
          body: JSON.stringify({ query }),
        });
      let res = await ask();
      // A server that has just started cannot answer yet.
      while (!res.ok) {
        await wait(50);
        res = await ask();
      }
      return ((await res.json()) as { rows: unknown[] }).rows.length;
    },
    /** Replaces what an object remembers. */
    async seed(service: string, key: string, state: Record<string, unknown>) {
      const res = await fetch(`${restate.admin}/services/${service}/state`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          object_key: key,
          new_state: Object.fromEntries(
            Object.entries(state).map(([name, value]) => [
              name,
              [...Buffer.from(JSON.stringify(value))],
            ]),
          ),
        }),
      });
      assert.ok(res.ok);
    },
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
    assert.equal(await n.calls("FetchRecord/run"), 0);
    assert.equal(await n.calls("SitePacer/pinal~assessor/acquire"), 0);
  },
);

const ADVANCE = "SourceWorker/pinal~assessor/advanceBatched";
const SOURCE_DONE = "HarvestFleet/studio/sourceDone";
const RECONCILE = "HarvestFleet/studio/reconcile";
const ok = async () => ({ ok: true, report: {} });

test(
  "on real Restate, a source goes from turn to turn without the fleet",
  live,
  async (t) => {
    const n = await setup(t, 20, { batchSize: 2, pacing: { minGapMs: 0 } });
    // The fleet looks once, so nobody else could start the next turn.
    n.settings.interval = 600_000;
    await n.startNode(fakeCli(ok));
    await n.finished();
    while (!(await n.calls(SOURCE_DONE))) await wait(20);
    assert.equal(await n.calls(ADVANCE), 10);
    assert.equal(await n.calls(SOURCE_DONE), 1);
  },
);

test(
  "on real Restate, stop ends a source that goes on by itself",
  live,
  async (t) => {
    const n = await setup(t, 400, { batchSize: 2, pacing: { minGapMs: 20 } });
    n.settings.interval = 600_000;
    let fetches = 0;
    await n.startNode(
      fakeCli(async () => {
        fetches++;
        return ok();
      }),
    );
    while ((await n.calls(ADVANCE)) < 5) await wait(20);
    while (!existsSync(join(n.root, "config.applied.json"))) await wait(20);
    await countyCommand(n.settings, "stop", ["pinal"], () => {});
    const stopped = Date.now();
    const asked = fetches;
    while (!(await n.calls(SOURCE_DONE))) await wait(20);
    assert.ok(Date.now() - stopped < 5000);
    const turns = await n.calls(ADVANCE);
    await wait(500);
    assert.equal(await n.calls(ADVANCE), turns);
    // Those that already had their permit.
    assert.ok(fetches - asked <= 2, `${fetches - asked} fetches`);
    assert.ok(fetches < 400);
  },
);

test(
  "on real Restate, an update that waits ends a source that goes on by itself",
  live,
  async (t) => {
    const n = await setup(t, 400, { batchSize: 2, pacing: { minGapMs: 20 } });
    let fetches = 0;
    await n.startNode(
      fakeCli(async () => {
        fetches++;
        return ok();
      }),
    );
    while ((await n.calls(ADVANCE)) < 5) await wait(20);

    const { send } = process;
    t.after(() => {
      process.send = send;
      delete process.env.MINING_RELEASES;
    });
    const upgrade = Promise.withResolvers<unknown>();
    process.env.MINING_RELEASES = n.root;
    process.send = (message: { upgrade?: string }) => {
      if (message.upgrade) upgrade.resolve(message.upgrade);
      return true;
    };
    const version = "9.9.9";
    await n.seed("NodeUpdater", "studio", {
      platform: {
        checkedAt: Date.now(),
        checkId: platformCheckId(platformFeed()!),
        result: "staged",
        version,
      },
    });
    const staged = Date.now();
    assert.equal(await upgrade.promise, version);
    assert.ok(Date.now() - staged < 5000);
    const asked = fetches;
    await wait(500);
    assert.equal(fetches, asked);
    assert.ok(fetches < 400);
    assert.equal(await n.calls(ADVANCE), await n.calls(ADVANCE, "completed"));
  },
);

test(
  "on real Restate, the node restarts soon after the last download ends, not at the next regular pass",
  live,
  async (t) => {
    const n = await setup(t, 1, {});
    n.settings.interval = 8000;
    const { send } = process;
    t.after(() => {
      process.send = send;
      delete process.env.MINING_RELEASES;
    });
    await n.startNode(fakeCli(ok));
    await n.finished();
    while (!(await n.calls(SOURCE_DONE, "completed"))) await wait(20);
    const upgrade = Promise.withResolvers<unknown>();
    process.env.MINING_RELEASES = n.root;
    process.send = (message: { upgrade?: string }) => {
      if (message.upgrade) upgrade.resolve(message.upgrade);
      return true;
    };
    await n.seed("NodeUpdater", "studio", {
      platform: {
        checkedAt: Date.now(),
        checkId: platformCheckId(platformFeed()!),
        result: "staged",
        version: "9.9.9",
      },
    });
    // A download of another source, which ends during the wait for it.
    await n.seed("HarvestFleet", "studio", {
      "busy:cli:source:other~list": Date.now() + 60_000,
    });
    const draining = async () => {
      const url = n.settings.ingress + "/HarvestFleet/studio/status";
      const res = await fetch(url, { method: "POST" });
      return ((await res.json()) as { draining?: boolean } | null)?.draining;
    };
    while (!(await draining())) await wait(50);
    await n.seed("HarvestFleet", "studio", {});
    const ended = Date.now();
    assert.equal(await upgrade.promise, "9.9.9");
    const late = Date.now() - ended;
    assert.ok(late < 4000, `${late} ms after the download`);
  },
);

test(
  "on real Restate, a cooldown of the site holds a source that goes on by itself",
  live,
  async (t) => {
    const n = await setup(t, 400, { batchSize: 2, pacing: { minGapMs: 20 } });
    let fetches = 0;
    await n.startNode(
      fakeCli(async () => {
        fetches++;
        return ok();
      }),
    );
    while ((await n.calls(ADVANCE)) < 5) await wait(20);
    // As another source of the same site would leave it after an HTTP 429.
    await n.seed("SitePacer", "pinal~assessor", {
      site: { leases: {}, next: Date.now() + 900_000, day: 0, count: 0 },
    });
    while (!(await n.calls(SOURCE_DONE))) await wait(20);
    const asked = fetches;
    const turns = await n.calls(ADVANCE);
    await wait(1000);
    assert.equal(fetches, asked);
    assert.equal(await n.calls(ADVANCE), turns);
    assert.ok(
      n.db
        .select()
        .from(requests)
        .all()
        .every((r) => !r.attempts),
    );
  },
);

test(
  "on real Restate, fleet passes that piled up shrink to one while work goes on being finished",
  live,
  async (t) => {
    const n = await setup(t, 1, {});
    n.settings.interval = 600_000;
    await n.startNode(fakeCli(ok), {
      diskProbe: async () => {
        await wait(100);
        return 500e9;
      },
    });
    await n.finished();
    // Each pass measures the disk, and so outlasts the work finished meanwhile.
    await n.seed("GarbageCollector", "studio", {
      status: { lastRun: { finishedAt: Date.now() + 86_400_000 } },
    });

    // Finishes some work of another county all the time.
    const busyCounty = r.service({
      name: "BusyCounty",
      handlers: {
        run: async (ctx: r.Context) => {
          // More than fit into the time limit of the test: it needs them all along.
          for (let i = 0; i < 5000; i++) {
            ctx
              .objectSendClient<{
                done: (
                  ctx: r.ObjectContext,
                  result: { name: string; again: boolean },
                ) => Promise<void>;
              }>({ name: "HarvestFleet" }, "studio")
              .done({ name: "other", again: true });
            // Slower than the fleet takes it in. Otherwise the passes wait
            // longer and longer behind it.
            await ctx.sleep(100);
          }
        },
      },
    });
    const server = createServer(
      r.createEndpointHandler({ services: [busyCounty] }),
    );
    const { port, admin, ingress } = n.settings;
    server.listen(port + 1, "127.0.0.1");
    await once(server, "listening");
    t.after(() => server.close());
    const post = async (url: string, body?: object) => {
      const res = await fetch(url, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: body && JSON.stringify(body),
      });
      assert.ok(res.ok, url);
    };
    await post(admin + "/deployments", {
      uri: `http://127.0.0.1:${port + 1}/`,
    });

    const waiting = () => n.calls(RECONCILE, "pending", "ready");
    await post(ingress + "/BusyCounty/run/send");
    // These carry no ID, like those that an earlier release left in the queue,
    // each with finished work behind it.
    for (let i = 0; i < 8; i++) {
      await post(ingress + "/HarvestFleet/studio/reconcile/send");
      await wait(50);
    }
    assert.ok((await waiting()) >= 5);
    const before = await n.calls(RECONCILE);
    while ((await n.calls(RECONCILE)) < before + 25) await wait(20);
    for (let i = 0; i < 20; i++) {
      const count = await waiting();
      assert.ok(count <= 1, `${count} wait`);
      await wait(20);
    }
    // The work goes on, and so do the passes.
    const later = await n.calls(RECONCILE);
    while ((await n.calls(RECONCILE)) === later) await wait(20);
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
    const { config, ingress } = n.settings;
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
    await n.seed("SitePacer", "portal", { site });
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
    const n = await setup(t, 40, {
      batchSize: 4,
      pacing: { minGapMs: 100, concurrency: 4 },
    });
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
    // The turns went on where they were, each once.
    while (!(await n.calls(SOURCE_DONE))) await wait(20);
    assert.equal(await n.calls(ADVANCE), 10);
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
