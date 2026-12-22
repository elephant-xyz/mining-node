import assert from "node:assert/strict";
import { existsSync } from "node:fs";
import { mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { setTimeout as wait } from "node:timers/promises";
import { readConfig } from "../src/config.ts";
import { countyCommand } from "../src/county-cli.ts";
import { openCountyDb } from "../src/county-db.ts";
import { records } from "../src/county-schema.ts";
import { start } from "../src/main.ts";
import type { Cli } from "../src/mortgage-publish.ts";
import {
  crash,
  handleFakeFetch,
  markCountyMigrated,
  pinalPlanReport,
  startRestate,
} from "./shared-input-harness.ts";

const binary = process.env.RESTATE_SERVER;
const live = { skip: !binary, timeout: 90_000 };

/** An installation from before county files: Pinal runs, Yuma does not. */
async function setup(t: TestContext) {
  const root = await mkdtemp(join(tmpdir(), "settings-live-"));
  const { port, admin, ingress } = await startRestate(t, binary!, root);
  const parcels = Array.from({ length: 30 }, (_, i) => String(i + 1));
  const list = join(root, "parcels.csv");
  await writeFile(list, ["parcel_id", ...parcels, ""].join("\n"));
  const config = join(root, "config.yaml");
  const county = {
    owner: "studio",
    state: "AZ",
    hosts: ["assessor.pinal.example.org"],
    dataGroups: ["County"],
    retryMs: 1000,
    sources: { assessor: { list, pacing: { minGapMs: 50, concurrency: 2 } } },
  };
  const text = JSON.stringify({
    nodeId: "studio",
    storage: { provider: "filesystem", root },
    counties: {
      pinal: { enabled: true, ...county },
      yuma: { enabled: false, ...county },
    },
  });
  await writeFile(config, text);
  for (const name of ["pinal", "yuma"])
    markCountyMigrated(root, name, readConfig(text));
  const db = openCountyDb(root, "04021");
  t.after(() => db.$client.close());

  const fetched: string[] = [];
  const n = {
    root,
    config,
    text,
    parcels,
    fetched,
    /** What each call of the CLI waits for. */
    hold: async (_what: "plan" | "fetch") => {},
    saved: () => db.select().from(records).all().length,
    countyFile: (name: string) => join(root, "counties", name + ".yaml"),
    async startNode() {
      const cli: Cli = async (args) => {
        if (args.includes("--plan")) {
          await n.hold("plan");
          return { ok: true, report: pinalPlanReport() };
        }
        if (args[0] !== "prepare") return crash("no transforms here");
        await handleFakeFetch(args, (row) => {
          fetched.push((JSON.parse(row) as { parcel_id: string }).parcel_id);
          return "zip:" + row;
        });
        await n.hold("fetch");
        return { ok: true, report: {} };
      };
      const app = await start({
        config,
        admin,
        ingress,
        port: port + 3,
        // Only commands make the fleet look again.
        interval: 600_000,
        serviceOptions: {
          root,
          resolve: async () => ({ cli, version: "test" }),
          diskProbe: async () => 500e9,
        },
      });
      let closed: Promise<void> | undefined;
      const close = () => (closed ??= app.close());
      t.after(close);
      return close;
    },
    /** Types a command and returns what it prints. */
    async type(command: string, ...counties: string[]) {
      const lines: string[] = [];
      await countyCommand({ config, ingress }, command, counties, (line) =>
        lines.push(line),
      );
      return lines.join("\n");
    },
    upgraded: async () => {
      while (!existsSync(join(root, "config.applied.json"))) await wait(20);
    },
  };
  return n;
}

test(
  "on real Restate, stop ends the requests of work under way and start goes on without repeating any",
  live,
  async (t) => {
    const n = await setup(t);
    const close = await n.startNode();
    await n.upgraded();
    while (n.saved() < 5) await wait(5);
    assert.match(await n.type("stop", "pinal"), /pinal\s+stopped/);
    const asked = n.fetched.length;
    await wait(1500);
    assert.equal(n.fetched.length, asked);
    const saved = n.saved();
    assert.ok(saved >= 5 && saved < 30, `${saved} saved`);
    await close();

    // Neither file speaks for the county any more.
    await writeFile(n.countyFile("pinal"), "owner: [");
    await n.startNode();
    assert.match(await n.type("status"), /pinal\s+stopped.*not valid YAML/);
    await wait(1000);
    assert.equal(n.fetched.length, asked);

    const { enabled: _, ...pinal } = JSON.parse(n.text).counties.pinal;
    await writeFile(n.countyFile("pinal"), JSON.stringify(pinal));
    assert.match(await n.type("start", "pinal"), /pinal\s+running/);
    while (n.saved() < 30) await wait(20);
    assert.deepEqual(
      n.fetched.toSorted((a, b) => +a - +b),
      n.parcels,
    );
    assert.equal(await readFile(n.config, "utf8"), n.text);
  },
);

test(
  "on real Restate, commands wait for no fleet pass, but for the first one to prove the upgrade",
  live,
  async (t) => {
    const n = await setup(t);
    let planning = Promise.withResolvers<void>();
    let release = Promise.withResolvers<void>();
    n.hold = async (what) => {
      if (what !== "plan") return;
      planning.resolve();
      await release.promise;
    };
    t.after(() => release.resolve());
    await n.startNode();
    await planning.promise;
    // Until then the previous release may have to take over with config.yaml.
    await assert.rejects(n.type("stop", "pinal"), /still starting/);
    assert.match(await n.type("status"), /pinal\s+running/);
    assert.ok(!existsSync(join(n.root, "config.applied.json")));
    assert.ok(!existsSync(n.countyFile("pinal")));
    release.resolve();
    await n.upgraded();

    // Yuma cannot be planned for now, which keeps the fleet busy.
    planning = Promise.withResolvers();
    release = Promise.withResolvers();
    await n.type("start", "yuma");
    await planning.promise;
    const began = Date.now();
    await n.type("stop", "pinal", "yuma");
    const status = await n.type("status");
    assert.ok(Date.now() - began < 5000);
    assert.match(status, /pinal\s+stopped[^]*yuma\s+stopped/);
    const asked = n.fetched.length;
    await wait(500);
    assert.equal(n.fetched.length, asked);
  },
);

test(
  "on real Restate, a refused county leaves the running ones at work",
  live,
  async (t) => {
    const n = await setup(t);
    const go = Promise.withResolvers<void>();
    n.hold = async (what) => {
      if (what === "fetch" && n.fetched.length > 5) await go.promise;
    };
    await n.startNode();
    await n.upgraded();
    while (n.fetched.length < 6) await wait(5);
    const before = await n.type("status");
    const yuma = await readFile(n.countyFile("yuma"), "utf8");

    await writeFile(n.countyFile("yuma"), yuma + "\nretryMs: hunter2");
    await writeFile(
      n.countyFile("pinal"),
      (await readFile(n.countyFile("pinal"), "utf8")).replace("50", "hunter2"),
    );
    for (const [command, name] of [
      ["start", "yuma"],
      ["apply", "pinal"],
    ])
      await assert.rejects(n.type(command, name), (e: Error) => {
        assert.match(e.message, new RegExp(`${name}|not valid YAML`));
        assert.doesNotMatch(e.message, /hunter2/);
        return true;
      });
    // The settings of both are what they were, digest and all.
    const digests = (text: string) => text.match(/(running|stopped) +\w{16}/g);
    assert.equal(digests(before)?.length, 2);
    assert.deepEqual(digests(await n.type("status")), digests(before));
    go.resolve();
    while (n.saved() < 30) await wait(20);
    assert.equal(n.fetched.length, 30);
  },
);
