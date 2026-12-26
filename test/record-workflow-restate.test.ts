import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import { existsSync } from "node:fs";
import { chmod, mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { test, type TestContext } from "node:test";
import { setTimeout as wait } from "node:timers/promises";
import { eq } from "drizzle-orm";
import { records, steps } from "../src/county-schema.ts";
import { transformWorkerKey } from "../src/dataset-dispatch.ts";
import {
  COMMIT_A,
  countyRows,
  openMigratedCounty,
  PINAL_GROUPS,
  pinalConfig,
  pinalPlan,
  planReport,
  reprocessReq,
  seedRecords,
  startRestate,
  writeOwner,
} from "./shared-input-harness.ts";

const restateBin = process.env.RESTATE_SERVER;

/**
 * A slow CLI. While the file `block` exists, the tax transform reports that it
 * is blocked.
 */
const fakeCli = (root: string, transformMs: number, validateMs: number) => `
import { existsSync, readFileSync, writeFileSync } from "node:fs";
const args = process.argv.slice(2).filter((a) => a !== "--json");
const flag = (name) => args[args.indexOf(name) + 1];
const answer = (report, code = 0) => {
  process.stdout.write(JSON.stringify(report));
  process.exitCode = code;
};
// Counts the time Node needs to start as part of the work.
const busy = (ms) => new Promise((done) => setTimeout(done, ms - performance.now()));
if (args[0] === "--version") process.stdout.write("elephant-cli 2.12.0");
else if (args.includes("--plan")) answer(${JSON.stringify(planReport(pinalPlan(COMMIT_A)))});
else if (args[0] === "validate") {
  await busy(${validateMs});
  answer({ command: "validate", input: args[1], valid: true, error_count: 0, data_groups: 1 });
} else if (args[0] === "transform") {
  const transform = flag("--transform");
  const input_zip = flag("--input-zip");
  const row = readFileSync(input_zip, "utf8");
  const blocked = transform === "tax" && existsSync(${JSON.stringify(join(root, "block"))});
  await busy(${transformMs});
  const script = {
    transform, dataset: "parcel_detail", step: "transform", state: "AZ", county: "Pinal",
    data_group: ${JSON.stringify(PINAL_GROUPS)}[transform],
    repository: "elephant-xyz/cli-configurations",
    commit: process.env.ELEPHANT_CLI_CONFIGURATIONS_REF,
    path: "states/AZ/Pinal/transforms/" + transform + "/handler.js",
    sha256: "a".repeat(64),
  };
  const report = { command: "transform", mode: "handler", input_zip, script };
  if (blocked) answer({ ...report, outcome: "blocked", reason: "INCOMPATIBLE_HANDLER" }, 1);
  else {
    writeFileSync(flag("--output-zip"), "tx:" + transform + ":" + row);
    answer({ ...report, output_zip: flag("--output-zip") });
  }
} else answer({ error: "no sources in this test" }, 1);
`;

/** A node in its own process, so it can be killed like in a power cut. */
async function pinalNode(
  t: TestContext,
  { transformMs = 300, validateMs = 60, ...countyConfig } = {} as {
    transformMs?: number;
    validateMs?: number;
    recordConcurrency?: number;
  },
) {
  const plan = pinalPlan(COMMIT_A);
  // startRestate removes it once the server has stopped.
  const root = await mkdtemp(join(tmpdir(), "record-restate-"));
  const data = join(root, "data");
  const cli = join(root, "cli.mjs");
  const list = join(root, "pinal.csv");
  await mkdir(join(data, "progress", "owners"), { recursive: true });
  await writeOwner(join(data, "progress", "owners", "pinal.json"));
  await writeFile(
    cli,
    `#!${process.execPath}${fakeCli(root, transformMs, validateMs)}`,
  );
  await chmod(cli, 0o755);
  await writeFile(list, "parcel_id\nunused\n");
  await writeFile(
    join(root, "config.yaml"),
    JSON.stringify({
      nodeId: "studio",
      platform: false,
      transformConcurrency: 16,
      storage: { provider: "filesystem", root: data },
      counties: {
        pinal: {
          enabled: true,
          owner: "studio",
          ...pinalConfig(list),
          ...countyConfig,
        },
      },
    }),
  );
  let app: ChildProcess | undefined;
  const kill = async () => {
    if (!app || app.exitCode !== null || app.signalCode !== null) return;
    const exit = once(app, "exit");
    app.kill("SIGKILL");
    await exit;
  };
  t.after(kill);
  const { port, ingress, admin } = await startRestate(t, restateBin!, root);
  const db = openMigratedCounty(t, data, plan);
  return {
    root,
    data,
    ingress,
    db,
    kill,
    async start() {
      app = spawn(process.execPath, [resolve("src/app.ts")], {
        cwd: root,
        stdio: "inherit",
        env: {
          ...process.env,
          ELEPHANT_CLI_BIN: cli,
          MINING_RESTATE_ADMIN_PORT: new URL(admin).port,
          MINING_RESTATE_INGRESS_PORT: new URL(ingress).port,
          MINING_WORKER_PORT: String(port + 3),
        },
      });
      // A pass waits only a second until the county has its plan, and the next
      // one comes five minutes later.
      const ask = (handler: string, body?: string) =>
        fetch(`${ingress}/HarvestFleet/studio/${handler}`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body,
        });
      for (const end = Date.now() + 60_000; Date.now() < end; await wait(100)) {
        const pinned = await ask("pinnedPlan", '"pinal"');
        if (pinned.ok && (await pinned.json())) return;
        await ask("reconcile");
      }
      assert.fail("the county got no plan");
    },
    seed: (rows: string[], firstIndex = 1) =>
      seedRecords(data, db, plan, rows, { firstIndex }),
    ...countyRows(db),
  };
}

async function until(what: string, check: () => boolean, seconds = 40) {
  for (const end = Date.now() + seconds * 1000; !check(); await wait(50))
    assert.ok(Date.now() < end, "timed out waiting for " + what);
}

const rows = (prefix: string, count: number) =>
  Array.from({ length: count }, (_, i) => `${prefix}-${i}`);

test(
  "records survive a killed node and wait out a blocked transform",
  { skip: !restateBin, timeout: 120000 },
  async (t) => {
    const n = await pinalNode(t);
    const ids = await n.seed(rows("P", 60));
    await n.start();

    await until("the first outputs", () => n.outputs("Tax").length >= 15);
    await n.kill();
    const beforeRestart = n.outputs("Tax").length;
    assert.ok(beforeRestart < 60);
    await n.start();
    await until(
      "all inputs to be deleted",
      () =>
        n.db
          .select()
          .from(records)
          .where(eq(records.cleanupPhase, "deleted"))
          .all().length === 60,
    );

    const checkOutputs = (group: string, inputs: string[]) => {
      const outputs = n.outputs(group);
      assert.deepEqual(
        outputs.map((o) => o.position),
        inputs.map((_, i) => i),
      );
      assert.deepEqual(
        outputs.map((o) => o.lineage.inputArchiveId).sort(),
        inputs.toSorted(),
      );
    };
    for (const group of Object.values(PINAL_GROUPS)) checkOutputs(group, ids);
    assert.ok(
      n.db
        .select()
        .from(steps)
        .all()
        .every((s) => s.attempts === 1),
    );

    await writeFile(join(n.root, "block"), "");
    const later = await n.seed(rows("Q", 12), 61);
    const taxSteps = () =>
      n.db
        .select()
        .from(steps)
        .where(eq(steps.transformId, "tax"))
        .all()
        .filter((s) => later.includes(s.archiveId));
    await until(
      "the other transforms to pass the blocked one",
      () =>
        n.outputs("County").length === 72 &&
        n.outputs("Sales History").length === 72,
    );
    const blocked = taxSteps().filter((s) => s.status === "blocked");
    assert.equal(blocked.length, 1);
    assert.equal(n.outputs("Tax").length, 60);

    await rm(join(n.root, "block"));
    const response = await fetch(
      `${n.ingress}/TransformWorker/${transformWorkerKey("04021", "parcel_detail", "tax", COMMIT_A)}/reprocess`,
      {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(
          reprocessReq(blocked[0].archiveId, "op-1", {
            expectedStatus: "blocked",
          }),
        ),
      },
    );
    assert.equal(response.status, 200, await response.clone().text());
    await until("the resumed transform", () => n.outputs("Tax").length === 72);
    for (const group of Object.values(PINAL_GROUPS))
      checkOutputs(group, [...ids, ...later]);
  },
);

test(
  "a node killed while it deletes ZIPs mid-wave with many records in work loses and repeats no result",
  { skip: !restateBin, timeout: 120000 },
  async (t) => {
    const total = 300;
    const n = await pinalNode(t, {
      transformMs: 0,
      validateMs: 0,
      recordConcurrency: 64,
    });
    const ids = await n.seed(rows("P", total));
    const deleted = () =>
      n.db
        .select()
        .from(records)
        .where(eq(records.cleanupPhase, "deleted"))
        .all().length;
    const gone = () =>
      ids.filter((id) => !existsSync(join(n.data, n.record(id).location)));
    await n.start();
    // The database hears of them only once the whole batch is gone.
    await until("the first deletions", () => gone().length > 0, 90);
    await n.kill();
    assert.ok(n.outputs("Tax").length < total, "killed mid-wave");
    for (const id of gone())
      for (const group of Object.values(PINAL_GROUPS)) {
        const made = n
          .outputs(group)
          .find((o) => o.lineage.inputArchiveId === id);
        assert.ok(made && existsSync(join(n.data, made.location)), id);
      }

    await n.start();
    await until("all ZIPs to be deleted", () => deleted() === total, 90);
    for (const group of Object.values(PINAL_GROUPS))
      assert.deepEqual(
        n
          .outputs(group)
          .map((o) => o.lineage.inputArchiveId)
          .sort(),
        ids.toSorted(),
      );
    assert.equal(gone().length, total);
    assert.ok(
      n.db
        .select()
        .from(steps)
        .all()
        .every((s) => s.attempts === 1),
    );
  },
);
