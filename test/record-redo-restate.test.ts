import assert from "node:assert/strict";
import { fork, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import {
  appendFile,
  mkdir,
  mkdtemp,
  readFile,
  rm,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { setTimeout as wait } from "node:timers/promises";
import { eq } from "drizzle-orm";
import { countyDbs } from "../src/county-db.ts";
import type { CountyPlan } from "../src/county-plan.ts";
import {
  county,
  publications,
  records,
  redos,
  requests,
  steps,
} from "../src/county-schema.ts";
import { HEARTBEAT_URL, heartbeats, type Heartbeat } from "../src/heartbeat.ts";
import { sourceRecordKey } from "../src/input-state.ts";
import type {
  RedoPreview,
  RedoResult,
  RedoStatus,
  RedoStopResult,
} from "../src/record-redo.ts";
import type {
  RetainedWorksPage,
  SharedPublisherStatus,
} from "../src/shared-publisher.ts";
import {
  appliedSettings,
  changeCounties,
  COMMIT_A,
  COMMIT_B,
  countyRows,
  openMigratedCounty,
  PINAL_GROUPS,
  pinalConfig,
  pinalPlan,
  sha256,
  startRestate,
  writeOwner,
} from "./shared-input-harness.ts";

const restateBin = process.env.RESTATE_SERVER;
const TAX = "transform:parcel_detail:tax";

// The fleet looks at a source whose list is done once a minute.
async function until(
  what: string,
  check: () => unknown,
  seconds = 100,
): Promise<void> {
  for (const end = Date.now() + seconds * 1000; !(await check());)
    await wait(50).then(() =>
      assert.ok(Date.now() < end, "timed out waiting for " + what),
    );
}

async function pinalNode(t: TestContext, parcels: string[]) {
  // startRestate removes it once the server has stopped.
  const root = await mkdtemp(join(tmpdir(), "redo-restate-"));
  const list = join(root, "parcels.csv");
  const write = (name: string, lines: string[]) =>
    writeFile(join(root, name), lines.join("\n"));
  await write("parcels.csv", ["parcel_id", ...parcels, ""]);
  await write("commit", [COMMIT_A]);
  for (const name of ["calls", "held", "rejected"]) await write(name, []);
  const owner = join(root, "progress", "owners", "pinal.json");
  await mkdir(join(root, "progress", "owners"), { recursive: true });
  const config = join(root, "config.yaml");
  const counties = (generation: number) => ({
    pinal: {
      enabled: true,
      owner: "studio",
      generation,
      retryMs: 1000,
      ...pinalConfig(list),
      // Never on its own: the test runs the publisher.
      publish: {
        enabled: true,
        dryRun: false,
        schedule: { cron: "0 0 29 2 *", timeZone: "UTC" },
      },
    },
  });
  await writeOwner(owner, "studio", 1);
  await write("config.yaml", [
    JSON.stringify({
      nodeId: "studio",
      platform: false,
      storage: { provider: "filesystem", root },
      heartbeat: { ipAddress: "10.0.0.1" },
      counties: counties(1),
    }),
  ]);

  let app: ChildProcess | undefined;
  const kill = async () => {
    if (!app || app.exitCode !== null || app.signalCode !== null) return;
    const exit = once(app, "exit");
    app.kill("SIGKILL");
    await exit;
  };
  t.after(kill);
  const { port, ingress, admin } = await startRestate(t, restateBin!, root);
  const db = openMigratedCounty(t, root, pinalPlan());
  const start = () => {
    app = fork(join(import.meta.dirname, "redo-node.ts"), [
      root,
      JSON.stringify({
        config,
        admin,
        ingress,
        port: port + 3,
      }),
    ]);
  };
  const post = async <T>(path: string, body: unknown = {}) => {
    const res = await fetch(`${ingress}/${path}`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(body),
    });
    assert.ok(res.ok, `${path}: ${await res.clone().text()}`);
    return (await res.json()) as T;
  };
  const redo = <T>(handler: string, requestId: string) =>
    post<T>("RecordRedo/04021/" + handler, {
      requestId,
      county: "pinal",
      owner: "studio",
      generation: 2,
      configCommit: COMMIT_B,
      transform: "tax",
    });
  const databases = countyDbs(root);
  t.after(() => databases.close());
  return {
    root,
    db,
    ...countyRows(db),
    start,
    kill,
    write,
    post,
    redo,
    redoStatus: () =>
      fetch(`${ingress}/RecordRedo/04021/status`, { method: "POST" }).then(
        (res) => res.json() as Promise<RedoStatus>,
      ),
    calls: async (word = "") =>
      (await readFile(join(root, "calls"), "utf8"))
        .split("\n")
        .filter((call) => call.startsWith(word) && call),
    async switchTo(commit: string) {
      await write("commit", [commit]);
      await writeOwner(owner, "studio", 2);
      await changeCounties({ config, ingress }, counties(2));
      const planned = async () =>
        (
          await post<{ plan: CountyPlan } | null>(
            "HarvestFleet/studio/pinnedPlan",
            "pinal",
          )
        )?.plan.scriptsCommit;
      await until("the new scripts", async () => (await planned()) === commit);
      assert.equal(db.select().from(county).get()!.configCommit, COMMIT_A);
    },
    /** Publishes the tax records. Returns the published output per parcel. */
    async publish() {
      const run = () =>
        post<SharedPublisherStatus>("SharedPublisher/04021~tax/run");
      for (let i = 0; i < 2; i++) {
        const { stage, error } = await run();
        assert.match(stage, /^(published|unchanged)$/, error);
      }
      const { items } = await post<RetainedWorksPage>(
        "SharedPublisher/04021~tax/listRetainedWorks",
      );
      return Object.fromEntries(
        items
          .filter((item) => item.states.includes("published"))
          .map((item) => [item.lineage.recordKey, item.archive.sha256]),
      );
    },
    /** The heartbeat of the tax group: each stage as "done/expected status". */
    async beat() {
      const bodies: Heartbeat[] = [];
      await heartbeats(
        ingress,
        () => appliedSettings(config),
        databases,
        async (url, init) => {
          if (url !== HEARTBEAT_URL) return fetch(url, init);
          const { input } = JSON.parse(String(init!.body)) as {
            input: Heartbeat;
          };
          bodies.push(input);
          return new Response("{}");
        },
      )();
      const tax = bodies.find((b) => b.data_group === "tax");
      assert.ok(tax?.stages, JSON.stringify(bodies));
      return Object.fromEntries(
        Object.entries(tax.stages).map(([name, stage]) => [
          name,
          "done_count" in stage
            ? `${stage.done_count}/${stage.expected_count} ${stage.status}`
            : stage.status,
        ]),
      );
    },
  };
}

const keyOf = (parcel: string) =>
  sourceRecordKey({
    sourceId: "assessor",
    row: JSON.stringify({ parcel_id: parcel }),
  });
/** What is published when each parcel's tax record comes from this download. */
const taxOf = (downloads: Record<string, number>) =>
  Object.fromEntries(
    Object.entries(downloads).map(([parcel, n]) => [
      keyOf(parcel),
      sha256(`tax ${parcel} download ${n}`),
    ]),
  );

test(
  "on real Restate, finished records are redone beside normal work, and a stop leaves the rest as it was",
  { skip: !restateBin, timeout: 400_000 },
  async (t) => {
    const old = ["P1", "P2", "P3", "P4", "P5", "P6"];
    const n = await pinalNode(t, old);
    const cleaned = (count: number) => () =>
      n.db.$count(records, eq(records.cleanupPhase, "deleted")).sync() ===
      count;
    n.start();
    await until("the first version's work", cleaned(6));
    const first = taxOf({ P1: 1, P2: 1, P3: 1, P4: 1, P5: 1, P6: 1 });
    assert.deepEqual(await n.publish(), first);

    // A new config version alone redoes nothing.
    await n.switchTo(COMMIT_B);
    const before = await n.calls();
    assert.equal(before.length, 6 + 18);
    const preview = await n.redo<RedoPreview>("preview", "op-0");
    assert.deepEqual(preview, {
      records: 6,
      downloads: 6,
      withoutInput: 0,
      unfinished: 0,
    });
    assert.deepEqual(await n.calls(), before);
    assert.equal(n.db.$count(redos).sync(), 0);

    // While the redone transforms hang, new parcels come in and go through.
    const again = (parcel: string) => `tax ${parcel} download 2`;
    await n.write("held", old.map(again));
    await n.write("rejected", [again("P6")]);
    await appendFile(join(n.root, "parcels.csv"), "P7\nP8\n");
    const started = await n.redo<RedoResult>("start", "op-1");
    assert.equal(started.records, 6);
    const running = async () => (await n.calls("tax")).slice(6);
    await until("the redone transforms to run", async () =>
      old.every(
        (
          (calls) => (p: string) =>
            calls.includes(again(p))
        )(await running()),
      ),
    );
    await until("the new parcels", () => n.outputs("Tax").length === 8);
    const withNew = { ...first, ...taxOf({ P7: 1, P8: 1 }) };
    assert.deepEqual(await n.publish(), withNew);
    assert.equal((await n.redoStatus()).remaining, 6);
    assert.deepEqual(await n.beat(), {
      prepare: "8/8 COMPLETED",
      transform: "8/8 COMPLETED",
      upload: "8/8 COMPLETED",
      publish: "8/8 COMPLETED",
    });

    // Killed halfway, it goes on where it was.
    await n.kill();
    await n.write("held", ["P4", "P5"].map(again));
    n.start();
    await until("four redone records", async () => {
      const { remaining, transforms } = await n.redoStatus();
      return remaining === 2 && transforms[TAX].rejected === 1;
    });
    const redone = { ...withNew, ...taxOf({ P1: 2, P2: 2, P3: 2 }) };
    assert.equal(n.outputs("Tax").length, 11);
    assert.deepEqual(await n.publish(), redone);
    for (const output of n.outputs("Tax").slice(8))
      assert.equal(output.configCommit, COMMIT_B);

    // Stopped while the last two still run: their results are dropped.
    await until("the last two to run again", async () =>
      ["P4", "P5"].every(
        (
          (calls) => (p: string) =>
            calls.filter((call) => call === again(p)).length === 2
        )(await running()),
      ),
    );
    const stopped = await n.redo<RedoStopResult>("stop", "op-2");
    assert.equal(stopped.stopped, 2);
    await n.write("held", []);
    // Only the rejected one keeps its ZIP.
    await until("the ZIPs to go", cleaned(7));
    const { remaining, problems } = await n.redoStatus();
    assert.equal(remaining, 0);
    assert.deepEqual(
      problems.map((p) => [p.recordKey, p.status, p.reason]),
      [[keyOf("P6"), "rejected", "BAD_PAGE"]],
    );
    assert.equal(n.outputs("Tax").length, 11);
    assert.deepEqual(await n.publish(), redone);

    // One more new parcel: it counts as unpublished until it is published.
    await appendFile(join(n.root, "parcels.csv"), "P9\n");
    await until("the last parcel", cleaned(8));
    const waiting = await n.beat();
    assert.equal(waiting.transform, "9/9 COMPLETED");
    assert.equal(waiting.publish, "8/9 RUNNING");
    assert.deepEqual(await n.publish(), { ...redone, ...taxOf({ P9: 1 }) });
    assert.equal((await n.beat()).publish, "9/9 COMPLETED");

    // Every parcel is one record, was fetched once per version it was asked
    // for, and only its tax record was made again.
    assert.equal(n.db.$count(records).sync(), 9);
    assert.equal(n.db.$count(requests).sync(), 0);
    assert.deepEqual(
      (await n.calls("fetch")).sort(),
      [...old, ...old, "P7", "P8", "P9"].map((p) => "fetch " + p).sort(),
    );
    for (const transform of ["county", "sales_history"]) {
      assert.equal((await n.calls(transform)).length, 9);
      assert.equal(n.outputs(PINAL_GROUPS[transform]).length, 9);
    }
    assert.ok(
      n.db
        .select()
        .from(steps)
        .all()
        .every((step) => step.status === "completed"),
    );
    assert.equal(n.db.$count(publications).sync(), 11 + 1 + 18);
  },
);

test(
  "on real Restate, a rejected record whose ZIP is lost is downloaded again and published",
  { skip: !restateBin, timeout: 400_000 },
  async (t) => {
    const n = await pinalNode(t, ["P1", "P2", "P3"]);
    await n.write("rejected", ["tax P2 download 1", "tax P3 download 1"]);
    n.start();
    const rejected = () =>
      n.db.select().from(steps).where(eq(steps.status, "rejected")).all();
    await until("the first work", () => rejected().length === 2);
    await until(
      "the rest of it",
      () => n.db.$count(steps, eq(steps.status, "completed")).sync() === 7,
    );
    assert.deepEqual(await n.publish(), taxOf({ P1: 1 }));

    const record = (parcel: string) =>
      n.db
        .select()
        .from(records)
        .where(eq(records.recordKey, keyOf(parcel)))
        .get()!;
    await rm(join(n.root, record("P2").location));
    const kept = record("P3");
    const redo = <T>(handler: string) =>
      n.post<T>("RecordRedo/04021/" + handler, {
        requestId: "op-1",
        county: "pinal",
        owner: "studio",
        generation: 1,
        configCommit: COMMIT_A,
        source: "assessor",
        recordKeys: [keyOf("P2"), keyOf("P3")],
      });
    const { requestId, duplicate, ...started } =
      await redo<RedoResult>("start");
    assert.deepEqual([requestId, duplicate], ["op-1", false]);
    assert.deepEqual(started, {
      records: 1,
      downloads: 1,
      withoutInput: 0,
      unfinished: 0,
    });

    await until("the lost record", () => rejected().length === 1);
    await until("its tax output", () => n.outputs("Tax").length === 2);
    assert.deepEqual(await n.publish(), taxOf({ P1: 1, P2: 2 }));
    assert.deepEqual(record("P3"), kept);
    assert.deepEqual((await n.calls("fetch")).sort(), [
      "fetch P1",
      "fetch P2",
      "fetch P2",
      "fetch P3",
    ]);
  },
);
