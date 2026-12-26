import assert from "node:assert/strict";
import { mkdir, mkdtemp, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { setTimeout as wait } from "node:timers/promises";
import { count, eq } from "drizzle-orm";
import { start } from "../src/main.ts";
import { countyDbs, openCountyDb } from "../src/county-db.ts";
import {
  publications,
  records,
  requests,
  steps,
} from "../src/county-schema.ts";
import { HEARTBEAT_URL, heartbeats, type Heartbeat } from "../src/heartbeat.ts";
import type { Cli } from "../src/mortgage-publish.ts";
import { DRAIN_CONCURRENCY } from "../src/record-workflow.ts";
import type { SharedPublisherStatus } from "../src/shared-publisher.ts";
import {
  appliedSettings,
  changeCounties,
  cliFlag,
  COMMIT_A,
  COMMIT_B,
  COMMIT_C,
  fakeAtlas,
  fakePublishCli,
  fakeTransformReport,
  HOURLY_LIVE,
  handleFakeFetch,
  markMigrated,
  openGate,
  PINAL,
  pinalCountyCfg,
  pinalPlanReport,
  startRestate,
  writeOwner,
} from "./shared-input-harness.ts";

const restateBin = process.env.RESTATE_SERVER;
const PARCELS = 40;
/** So many transforms run freely under the first version. */
const FREE = 20;

test(
  "on real Restate, new scripts and a new plan in mid-run repeat nothing and lower no count",
  { skip: !restateBin, timeout: 600000 },
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), "config-change-restate-"));
    let app: Awaited<ReturnType<typeof start>> | undefined;
    // startRestate stops the server and removes the folder after this.
    t.after(() => app?.close());
    const { port, ingress, admin } = await startRestate(t, restateBin!, root);
    markMigrated(root, PINAL);
    const list = join(root, "pinal.csv");
    const parcels = Array.from({ length: PARCELS }, (_, i) => String(i + 1));
    await writeFile(list, ["parcel_id", ...parcels, ""].join("\n"));

    const plan = pinalPlanReport(COMMIT_A);
    const fetched: string[] = [];
    const transformed: string[] = [];
    const changed = Promise.withResolvers<void>();
    const publishing = fakePublishCli(plan);
    const cli: Cli = async (args, timeout, env) => {
      if (args.includes("--plan"))
        return { ok: true, report: structuredClone(plan) };
      if (args[0] === "prepare") {
        await wait(150);
        return handleFakeFetch(args, (row) => {
          fetched.push((JSON.parse(row) as { parcel_id: string }).parcel_id);
          return row;
        });
      }
      if (args[0] !== "transform") return publishing.cli(args, timeout, env);
      const transform = cliFlag(args, "--transform");
      const input = cliFlag(args, "--input-zip");
      const commit = env!.ELEPHANT_CLI_CONFIGURATIONS_REF!;
      const nth = transformed.push(`${transform} ${commit}`);
      await wait(150);
      // The change must come in mid-run, however long the first publish takes.
      if (commit === COMMIT_A && nth > FREE) await changed.promise;
      await writeFile(cliFlag(args, "--output-zip"), `${transform} ${input}`);
      return fakeTransformReport({
        transform,
        dataset: "parcels",
        dataGroup: "County",
        state: "AZ",
        county: "pinal",
        commit,
      });
    };

    const config = join(root, "config.yaml");
    let generation = 0;
    const adopt = async (commit: string) => {
      plan.config_commit = commit;
      generation++;
      const owners = join(root, "progress", "owners");
      await mkdir(owners, { recursive: true });
      await writeOwner(join(owners, "pinal.json"), "studio", generation);
      const counties = {
        pinal: {
          enabled: true,
          owner: "studio",
          generation,
          ...pinalCountyCfg(list, HOURLY_LIVE, { retryMs: 1000 }),
        },
      };
      if (app) return changeCounties({ config, ingress }, counties);
      await writeFile(
        config,
        JSON.stringify({
          nodeId: "studio",
          platform: false,
          storage: { provider: "filesystem", root },
          heartbeat: { ipAddress: "203.0.113.7" },
          counties,
        }),
      );
    };
    await adopt(COMMIT_A);
    const load = () => appliedSettings(config);
    app = await start({
      config,
      admin,
      ingress,
      port: port + 3,
      interval: 250,
      serviceOptions: {
        root,
        gate: openGate,
        resolve: async () => ({ cli, version: "2.12.0" }),
        atlas: fakeAtlas().atlas,
      },
    });
    const db = openCountyDb(root, PINAL.fips);
    const dbs = countyDbs(root);
    t.after(async () => {
      db.$client.close();
      await dbs.close();
    });

    // What the dashboard gets, all the time.
    const highest: Record<string, number> = {};
    const beat = heartbeats(ingress, load, dbs, (async (
      url: string,
      init: RequestInit,
    ) => {
      if (url !== HEARTBEAT_URL) return fetch(url, init);
      const { input } = JSON.parse(String(init.body)) as { input: Heartbeat };
      for (const [name, stage] of Object.entries(input.stages ?? {})) {
        const done = "done_count" in stage ? stage.done_count! : 0;
        assert.ok(
          done >= (highest[name] ?? 0),
          `${name} fell from ${highest[name]} to ${done}`,
        );
        highest[name] = done;
      }
      return Response.json({});
    }) as typeof fetch);
    // Fails when nothing moves any more, however slow the machine is. The fleet
    // gives an interrupted source its next turn only after a minute.
    const until = async (what: string, check: () => boolean) => {
      let seen = "";
      for (let end = 0; !check(); await wait(50)) {
        const now = [
          fetched.length,
          transformed.length,
          db.$count(steps, eq(steps.status, "completed")).sync(),
          db.$count(records, eq(records.cleanupPhase, "deleted")).sync(),
        ].join();
        if (now !== seen) end = Date.now() + 90000;
        seen = now;
        assert.ok(Date.now() < end, `stuck at ${now}, waiting for ${what}`);
        await beat();
      }
    };
    const publish = async () => {
      const res = await fetch(`${ingress}/SharedPublisher/04021~county/run`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: "{}",
      });
      const status = (await res.json()) as SharedPublisherStatus;
      assert.ok(
        ["published", "unchanged"].includes(status.stage),
        status.error,
      );
      await beat();
      return status;
    };
    const completed = (transform: string, commit: string) =>
      db
        .select()
        .from(steps)
        .where(eq(steps.transformId, transform))
        .all()
        .filter((s) => s.configCommit === commit && s.status === "completed")
        .length;

    await until(
      "the first records",
      () => completed("property", COMMIT_A) >= 15,
    );
    await publish();
    await adopt(COMMIT_B);
    changed.resolve();
    // Only the scripts changed, so the rows stay under their version.
    await until("the rest", () => completed("property", COMMIT_A) === PARCELS);

    // Work that was under way was either kept or left to the new version.
    assert.deepEqual(
      fetched.toSorted((a, b) => +a - +b),
      parcels,
    );
    assert.ok(transformed.includes(`property ${COMMIT_A}`));
    assert.ok(transformed.includes(`property ${COMMIT_B}`));
    assert.ok(
      transformed.length <= PARCELS + DRAIN_CONCURRENCY,
      `${transformed.length} runs`,
    );
    const made = db
      .select({ by: publications.configCommit, outputs: count() })
      .from(publications)
      .groupBy(publications.configCommit)
      .all();
    assert.deepEqual(
      made.map(({ by }) => by),
      [COMMIT_A, COMMIT_B],
    );
    assert.ok(made[0].outputs >= 15);
    const second = await publish();
    assert.equal(second.activePin, COMMIT_A);
    assert.equal(second.counts.activeSlots, PARCELS);
    await until(
      "the ZIPs to be deleted",
      () =>
        db.$count(records, eq(records.cleanupPhase, "deleted")).sync() ===
        PARCELS,
    );

    // A new transform needs every record once more, into the same record.
    plan.transforms.deeds = { dataset: "parcels" };
    plan.publications.County.push("deeds");
    await adopt(COMMIT_C);
    await until("the deeds", () => completed("deeds", COMMIT_C) === PARCELS);
    assert.equal(completed("property", COMMIT_C), PARCELS);
    assert.deepEqual(
      fetched.toSorted((a, b) => +a - +b),
      parcels.flatMap((id) => [id, id]),
    );
    assert.equal(
      transformed.filter((x) => x.startsWith("property")).length <=
        PARCELS + DRAIN_CONCURRENCY,
      true,
    );
    assert.equal(db.$count(records).sync(), PARCELS);
    assert.equal(db.$count(requests).sync(), 0);
    const third = await publish();
    assert.equal(third.counts.activeSlots, 2 * PARCELS);
    assert.equal(highest.transform, 2 * PARCELS);
    assert.equal(highest.publish, 2 * PARCELS);
    assert.equal(highest.prepare, PARCELS);
  },
);
