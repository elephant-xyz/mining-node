import { existsSync } from "node:fs";
import { DatabaseSync } from "node:sqlite";
import { Worker } from "node:worker_threads";
import assert from "node:assert/strict";
import {
  appendFile,
  mkdir,
  readFile,
  readdir,
  rename,
  rm,
  stat,
  writeFile,
} from "node:fs/promises";
import { dirname, join } from "node:path";
import { test, type TestContext } from "node:test";
import { setImmediate, setTimeout } from "node:timers/promises";
import {
  cacheCandidate,
  dropSources,
  requireBaseline,
} from "../src/car-cache.ts";
import {
  garbageCollectionConfig,
  isSharedInputCounty,
  readConfig,
} from "../src/config.ts";
import { openCountyDb } from "../src/county-db.ts";
import { planCounty } from "../src/county-plan.ts";
import {
  publications,
  records,
  requests,
  sources,
  steps,
} from "../src/county-schema.ts";
import { transformConsumerId } from "../src/input-state.ts";
import type { SourceProgress } from "../src/source-worker.ts";
import {
  buildGroupCar,
  exportGroupCar,
  type CarBase,
} from "../src/cli-publish.ts";
import {
  countMined,
  readMissingYears,
  SharedPublisherCatalog,
} from "../src/shared-publisher-catalog.ts";
import AdmZip from "adm-zip";
import type {
  SharedCompactInput,
  SharedPublisherStatus,
} from "../src/shared-publisher.ts";
import {
  elephantCli,
  keepFree,
  withoutSources,
  type Cli,
} from "../src/mortgage-publish.ts";
import {
  moveRowsNext,
  addUnplanned,
  fakeCar,
  mayLack,
  readFakeCar,
  cliFlag,
  COMMIT_A,
  COMMIT_B,
  writeOwner,
  fakeAtlas,
  setupSharedNode,
  pinalCountyCfg,
  seedValidatedOutput,
  sha256,
  fakeList,
  fakePackages,
  fakePublishCli,
  listedZips,
  noRoom,
  NO_ROOM,
  pinalPlanReport,
  reconcile,
  tmpRoot,
  type HarnessHooks,
  stageUpdate,
} from "./shared-input-harness.ts";

test("CLI hash receives the confirmed root and composite key and emits only the merged CAR", async (t) => {
  const root = await tmpRoot(t, "car-build-");
  const outDir = join(root, "out"),
    list = join(root, "inputs.tsv"),
    zip = join(root, "output.zip");
  await mkdir(outDir);
  const path = join(root, "base.car");
  await writeFile(path, "100");
  await writeFile(zip, "200");
  const fake = fakePublishCli(pinalPlanReport());
  let reportedBase = "expected";
  const rootCid = "bagu" + sha256("100,200").slice(0, 16);
  const cli: Cli = async (args) => {
    if (args[0] === "hash") {
      assert.equal(cliFlag(args, "--base-cid"), "expected");
      assert.deepEqual(
        args.flatMap((x, i) => (x === "--identity-field" ? [args[i + 1]] : [])),
        ["parcel_identifier", "year"],
      );
      assert.ok(
        args.includes("--no-output-zip") && !args.includes("--output-zip"),
      );
      const base = await readFile(cliFlag(args, "--base-car"), "utf8");
      await writeFile(
        cliFlag(args, "--output-car"),
        base + "," + (await readFile((await listedZips(args))[0][1], "utf8")),
      );
      return {
        ok: true,
        report: {
          identity_fields: ["parcel_identifier", "year"],
          base_cid: reportedBase,
          car: { root: rootCid },
          records: {
            total: 2,
            added: 1,
            updated: 0,
            unchanged: 0,
            preserved: 1,
          },
        },
      };
    }
    if (args[0] === "validate")
      return {
        ok: true,
        report: { data_groups: 2, valid: true, root: rootCid },
      };
    return fake.cli(args);
  };
  const build = async () => {
    await writeFile(list, `change.zip\t${zip}\n`);
    return buildGroupCar({
      outDir,
      list,
      cli,
      state: "AZ",
      county: "pinal",
      groupKey: "county",
      incremental: {
        identity: ["parcel_identifier", "year"],
        base: { path, cid: "expected" },
      },
    });
  };
  const built = await build();
  assert.equal(await readFile(built.car, "utf8"), "100,200");
  assert.equal(built.records, 2);
  reportedBase = "wrong";
  await assert.rejects(build(), /hash report/);
});

async function makePublisher(
  t: TestContext,
  ranked = false,
  group = "County",
  groups = [group],
) {
  const root = await tmpRoot(t, "base-pub-");
  const gKey = group.toLowerCase();
  const dir = join(root, "publish-shared", "04021", gKey);
  const list = join(root, "list.csv");
  await writeFile(list, "parcel_id\n100\n");
  const report = {
    ...pinalPlanReport(COMMIT_A, groups),
    publication_identities: Object.fromEntries(
      groups.map((g) => [g, ["parcel_identifier"]]),
    ) as Record<string, string[]> | undefined,
  };
  if (ranked) {
    report.transforms.summary = { dataset: "parcels" };
    report.publications.County.push("summary");
    Object.assign(report, {
      publication_priority: {
        County: [
          { transform: "property", hosts: ["assessor.pinal.example.org"] },
          { transform: "summary", hosts: ["roll.example.org"] },
        ],
      },
    });
  }
  const { cli, uploads } = fakePublishCli(report);
  const network: { offline: boolean; validate?: Cli } = { offline: false };
  const inputs: string[][] = [];
  const validations: string[] = [];
  const faults: {
    lose?: string;
    skip?: string;
    empty?: string;
    protect?: string;
    /** Leaves `protected` out of the report. */
    silent?: boolean;
    /** Orders the records of a build with record keys another way. */
    reversed?: boolean;
    crashAt?: string;
    /** The step for which elephant-cli finds too little space. */
    fullAt?: string;
    before?: (command: string, args: string[]) => Promise<void>;
  } = {};
  const client: Cli = async (args, _timeout, env) => {
    await faults.before?.(args[0], args);
    const at = args[0] + (args.includes("--base-car") ? "+" : "");
    if (at.startsWith("hash") || at === "export-tables") {
      const keep = Number(cliFlag(args, "--keep-free"));
      assert.ok(Number.isSafeInteger(keep));
      if (keep >= RESERVE_GB * 1e9 || faults.fullAt === at) return noRoom;
    }
    if (faults.crashAt === at) {
      // The real CLI writes the CAR beside its destination first.
      if (args[0] === "hash")
        await writeFile(
          join(dirname(cliFlag(args, "--output-car")), ".tmpAb12Cd"),
          "partial",
        );
      throw Error("crash");
    }
    if (args.includes("--drop-sources")) {
      const base = await readFakeCar(cliFlag(args, "--base-car"));
      assert.ok(mayLack(args, base.lacks));
      const lacks = [...base.lacks, cliFlag(args, "--drop-sources")];
      await writeFile(cliFlag(args, "--output-car"), fakeCar(base.text, lacks));
      const root = "bagu" + sha256(base.text).slice(0, 16);
      return { ok: true, report: { car: { root } } };
    }
    if (args[0] === "hash") {
      const changes = (
        await Promise.all(
          (await listedZips(args)).map(([, path]) => readFile(path, "utf8")),
        )
      )
        .filter((s) => s !== faults.skip)
        .sort();
      inputs.push(changes);
      // Like the real CLI, a build without record keys keeps every record.
      if (!args.includes("--identity-field")) {
        const car = changes.join(",");
        await writeFile(cliFlag(args, "--output-car"), car);
        return {
          ok: true,
          report: {
            car: { root: "bagu" + sha256(car).slice(0, 16) },
            properties: changes.length,
            packed: changes.length,
          },
        };
      }
      if (ranked) {
        assert.equal(cliFlag(args, "--state"), "AZ");
        assert.equal(cliFlag(args, "--county"), report.input.county);
        assert.equal(cliFlag(args, "--data-group"), "County");
        assert.equal(
          env?.ELEPHANT_CLI_CONFIGURATIONS_REF,
          report.config_commit,
        );
      } else {
        assert.ok(
          !args.includes("--state") &&
            !args.includes("--county") &&
            !args.includes("--data-group"),
        );
      }
      const records = new Map<string, string>();
      let lacks: string[] = [];
      if (args.includes("--base-car")) {
        const car = await readFakeCar(cliFlag(args, "--base-car"));
        const base = car.text;
        lacks = car.lacks;
        assert.ok(mayLack(args, lacks), "a source archive is missing");
        assert.equal(
          "bagu" + sha256(base).slice(0, 16),
          cliFlag(args, "--base-cid"),
        );
        for (const s of base.split(",")) {
          const key = s.split("=")[0];
          if (records.has(key))
            return { ok: false, report: { error: "duplicate identity" } };
          records.set(key, s);
        }
      }
      const prior = records.size;
      // The manifest does not name the source of the record in the base.
      const packed = changes.filter((s) => s !== faults.empty);
      const kept = packed.filter((s) => s !== faults.protect);
      // Of one build's records, two with one key have to state the same facts.
      const facts = new Map(kept.map((s) => [s.split("=")[0], s]));
      if (kept.some((s) => facts.get(s.split("=")[0]) !== s))
        return {
          ok: false,
          report: { error: "duplicate identity in input batch" },
        };
      for (const s of kept) records.set(s.split("=")[0], s);
      const added = records.size - prior;
      const updated = kept.length - added;
      if (faults.lose) records.delete(faults.lose);
      const sorted = [...records.values()].sort();
      const text = (faults.reversed ? sorted.reverse() : sorted).join(",");
      await writeFile(cliFlag(args, "--output-car"), fakeCar(text, lacks));
      return {
        ok: true,
        report: {
          identity_fields: ["parcel_identifier"],
          base_cid: args.includes("--base-cid")
            ? cliFlag(args, "--base-cid")
            : null,
          car: {
            root: "bagu" + sha256(text).slice(0, 16),
          },
          properties: changes.length,
          packed: packed.length,
          records: {
            total: records.size,
            added,
            updated,
            unchanged: 0,
            preserved: records.size - kept.length,
            // With `silent` the counts add up, although a change is missing.
            ...(faults.silent
              ? { duplicates: packed.length - kept.length }
              : { duplicates: 0, protected: packed.length - kept.length }),
          },
        },
      };
    }
    if (args[0] === "validate") {
      validations.push(args[1]);
      if (network.validate && args.some((x) => x.includes(".validate-")))
        return network.validate(args);
      const { text: car, lacks } = await readFakeCar(args[1]);
      const root = "bagu" + sha256(car).slice(0, 16);
      if (!mayLack(args, lacks))
        return { ok: false, report: { valid: false, root, error_count: 1 } };
      return {
        ok:
          !args.includes("--expected-root") ||
          cliFlag(args, "--expected-root") === root,
        report: { data_groups: car.split(",").length, valid: true, root },
      };
    }
    if (args[0] === "upload" && network.offline) throw Error("offline");
    return cli(args);
  };
  const atlas = fakeAtlas();
  const hooks: HarnessHooks = {};
  const { cfg, h, runtime, ownerFile } = await setupSharedNode(
    root,
    "pinal",
    pinalCountyCfg(list, undefined, { dataGroups: groups }),
    client,
    hooks,
    atlas.atlas,
  );
  t.after(() => runtime.close());
  let listedUnder = COMMIT_A;
  /** Another version of the configuration, which only changes scripts. */
  const newScripts = async (commit: string, fields?: string[]) => {
    await h.invoke("HarvestFleet", "studio", "sourceDone", {
      name: "pinal",
      sourceId: "assessor",
      again: false,
    });
    report.config_commit = commit;
    report.publication_identities = fields ? { [group]: fields } : undefined;
    const generation = ++cfg.counties.pinal.generation;
    await writeOwner(ownerFile, "studio", generation);
    await reconcile(h);
  };
  /** One that the county's rows move to. */
  const repin = async (commit: string, fields?: string[]) => {
    moveRowsNext(root, "04021");
    listedUnder = commit;
    await newScripts(commit, fields);
  };
  await reconcile(h);
  const key = "04021~" + gKey;
  const run = (input: { dryRun?: boolean } = {}) =>
    h.invoke<SharedPublisherStatus>("SharedPublisher", key, "run", input);
  const status = () =>
    h.invoke<SharedPublisherStatus>("SharedPublisher", key, "status");
  const compact = async (input: SharedCompactInput = {}) => {
    await h.invoke("SharedPublisher", key, "compact", input);
    return status();
  };
  const mined = async () => (await status()).mined;
  const seed = async (
    recordKey: string,
    payload: string,
    redoRun?: number,
    transformId?: string,
  ) => {
    const { archive } = await seedValidatedOutput({
      root,
      recordKey,
      payload,
      runId: payload,
      redoRun,
      ...(transformId && {
        transformId,
        datasetId: report.transforms[transformId].dataset,
      }),
      publicationGroup: group,
      configCommit: report.config_commit,
      listedUnder,
      generation: cfg.counties.pinal.generation,
    });
    return join(root, archive.location);
  };
  const car = () => readFile(join(dir, "out", "pinal-county.car"), "utf8");
  return {
    root,
    cfg,
    h,
    hooks,
    report,
    dir,
    car,
    atlas,
    seed,
    run,
    compact,
    mined,
    inputs,
    network,
    uploads,
    repin,
    newScripts,
    validations,
    faults,
    runtime,
  };
}

/** Deletes nothing, so catalog and files stay as v0.1.281 left them. */
const keepZips = (cfg: object) =>
  Object.assign(cfg, {
    garbageCollection: {
      enabled: true,
      dryRun: true,
      diskPressure: { enabled: true, criticalWatermarkGB: 10 },
    },
  });

test("ranked publications forward pinned manifest selectors on initial and incremental hash", async (t) => {
  const { seed, run, atlas, inputs } = await makePublisher(t, true);
  await seed("100", "100=before");
  const first = await run();
  assert.equal(first.stage, "published", first.error);
  atlas.setPrStatus(first.pending!.pr, "merged");
  await seed("101", "101=after");
  const next = await run();
  assert.equal(next.stage, "published", next.error);
  assert.equal(inputs.length, 2);
});

test("shared publisher builds from the merged CAR and only passes new ZIPs to hash", async (t) => {
  const { seed, run, dir, inputs, atlas } = await makePublisher(t);
  const stored = await seed("100", "100=before");
  const first = await run();
  assert.equal(first.stage, "published", first.error);
  assert.ok(!existsSync(stored));
  atlas.setPrStatus(first.pending!.pr, "merged");
  await seed("101", "101=after");
  const next = await run();
  assert.equal(next.stage, "published", next.error);
  assert.deepEqual(inputs, [["100=before"], ["101=after"]]);
  assert.equal(
    await readFile(join(dir, "out", "pinal-county.car"), "utf8"),
    "100=before,101=after",
  );
});

test("before the first merge, repeated proposals retire old CARs but protect the Atlas baseline", async (t) => {
  const { atlas, cfg, dir, seed, run } = await makePublisher(t);
  const prior = "100=existing",
    cid = "bagu" + sha256(prior).slice(0, 16);
  cfg.counties.pinal.publish!.allowReplace = true;
  atlas.pages.set("counties/AZ/pinal.json", {
    county: "pinal",
    state: "AZ",
    fips: "04021",
    groups: { county: { cid, schema: "schema", tables: "tables" } },
  });
  const cars = join(dir, "cars");
  await mkdir(cars, { recursive: true });
  await writeFile(join(cars, cid + ".car"), prior);
  for (let i = 1; i <= 5; i++) {
    await seed(String(i), i + "=new");
    const s = await run();
    assert.equal(s.stage, "published", s.error);
    assert.ok((await stat(join(cars, s.pending!.cid + ".car"))).isFile());
  }
  const head = (await run()).pending!;
  assert.deepEqual(
    (await readdir(cars)).filter((n) => n.endsWith(".car")).sort(),
    [cid + ".car", head.cid + ".car"].sort(),
  );
});

test("a retry frees both failed CAR links before checking space only with intact inputs and base", async (t) => {
  const { seed, run, atlas, dir, cfg, network } = await makePublisher(t);
  keepZips(cfg);
  await seed("100", "100=one");
  const first = (await run()).pending!;
  atlas.setPrStatus(first.pr, "merged");
  const zip = await seed("200", "200=two");
  network.offline = true;
  const failed = await run();
  const out = join(dir, "out", "pinal-county.car");
  const car = join(dir, "cars", failed.lastBuild!.cid + ".car");
  const live = join(dir, "cars", first.cid + ".car");
  assert.equal((await stat(out)).ino, (await stat(car)).ino);
  Object.assign(cfg, {
    garbageCollection: {
      enabled: true,
      dryRun: false,
      retention: { previousCarDays: 0 },
      diskPressure: { enabled: true, criticalWatermarkGB: 999999 },
    },
  });
  cfg.counties.pinal.publish!.carBaseline = { gateway: "https://127.0.0.1:1" };
  await rm(live);
  await run();
  assert.ok((await stat(car)).isFile());
  await writeFile(live, "100=one");
  await writeFile(zip, "corrupt");
  await run();
  assert.ok((await stat(car)).isFile());
  await writeFile(zip, "200=two");
  await seed("300", "300=three");
  assert.match((await run()).error!, /insufficient disk space/i);
  for (const file of [out, car])
    await assert.rejects(stat(file), { code: "ENOENT" });
  assert.ok((await stat(live)).isFile());
});

test("replacing out preserves the sole CAR for open and uncertain proposals", async (t) => {
  for (const uncertain of [false, true]) {
    const { seed, run, atlas, dir, network } = await makePublisher(t);
    await seed("100", "100=one");
    if (uncertain)
      atlas.atlas.propose = async () => {
        throw Error("lost reply");
      };
    const first = await run();
    assert.equal(first.stage, uncertain ? "failed" : "published");
    const cached = join(dir, "cars", first.lastBuild!.cid + ".car");
    const ino = (await stat(cached)).ino;
    await rm(cached);
    await seed("200", "200=two");
    network.offline = true;
    assert.equal((await run()).stage, "failed");
    assert.equal((await stat(cached)).ino, ino);
  }
});

test("an open proposal survives a validation outage and a damaged output can be rebuilt", async (t) => {
  const { cfg, seed, run, dir, network } = await makePublisher(t);
  keepZips(cfg);
  await seed("100", "100=one");
  const first = (await run()).pending!;
  Reflect.deleteProperty(cfg, "garbageCollection");
  await rm(join(dir, "cars", first.cid + ".car"));
  const output = join(dir, "out", "pinal-county.car");
  await seed("200", "200=two");
  const bin = join(dir, "validator");
  network.validate = elephantCli(bin);
  assert.match((await run()).error!, /could not run/);
  assert.equal(await readFile(output, "utf8"), "100=one");
  network.validate = async () => ({
    ok: false,
    report: { error: "schemas unavailable" },
  });
  assert.equal((await run()).stage, "failed");
  assert.equal(await readFile(output, "utf8"), "100=one");
  network.validate = elephantCli(bin);
  await writeFile(output, "bad");
  await writeFile(
    bin,
    `#!/bin/sh
echo '{"error":"car header is not a map"}'
exit 2
`,
    { mode: 0o755 },
  );
  const next = await run();
  assert.equal(next.stage, "published", next.error);
  assert.equal(await readFile(output, "utf8"), "100=one,200=two");
});

test("full ZIP builds never cache a second CAR across proposals or merges", async (t) => {
  const { seed, run, atlas, dir, repin } = await makePublisher(t);
  await repin(COMMIT_B);
  await seed("100", "100=one");
  assert.equal((await run()).stage, "published");
  await seed("200", "200=two");
  const second = (await run()).pending!;
  atlas.setPrStatus(second.pr, "merged");
  await seed("300", "300=three");
  assert.equal((await run()).stage, "published");
  await assert.rejects(stat(join(dir, "cars")), { code: "ENOENT" });
});

test("an adopted legacy record is included once and only its copy goes", async (t) => {
  const { root, seed, run, atlas, inputs, dir } = await makePublisher(t);
  const legacy = join(root, "publish-runs", "pinal", "county", "validated");
  await mkdir(legacy, { recursive: true });
  const name = "run-0001.zip";
  await writeFile(join(legacy, name), "100=original");
  const first = await run();
  assert.equal(first.stage, "published", first.error);
  assert.ok(!existsSync(join(dir, "legacy-validated", name)));
  atlas.setPrStatus(first.pending!.pr, "merged");
  await seed("200", "200=additional");
  const next = await run();
  assert.equal(next.stage, "published", next.error);
  assert.deepEqual(inputs, [["100=original"], ["200=additional"]]);
  await assert.rejects(stat(join(dir, "legacy-validated", name)), {
    code: "ENOENT",
  });
  assert.ok((await stat(join(legacy, name))).isFile());
});

test("a new manifest revision with the same key can extend the previous CAR without any local identity settings", async (t) => {
  const { cfg, seed, run, atlas, dir, repin, inputs } = await makePublisher(t);
  assert.equal(cfg.counties.pinal.publish!.carBaseline, undefined);
  const staged = await seed("100", "100=first");
  const first = await run();
  atlas.setPrStatus(first.pending!.pr, "merged");
  await run();
  await assert.rejects(stat(staged), { code: "ENOENT" });
  await repin(COMMIT_B, ["parcel_identifier"]);
  await seed("200", "200=second");
  const next = await run();
  assert.equal(next.stage, "published", next.error);
  assert.equal(next.activePin, COMMIT_B);
  assert.deepEqual(inputs, [["100=first"], ["200=second"]]);
  assert.equal(
    await readFile(join(dir, "out", "pinal-county.car"), "utf8"),
    "100=first,200=second",
  );
});

test("new scripts go on with the same list of outputs, and make the next CAR", async (t) => {
  const p = await makePublisher(t);
  await p.seed("100", "100=first");
  const first = await p.run();
  p.atlas.setPrStatus(first.pending!.pr, "merged");
  await p.run();
  await p.newScripts(COMMIT_B, ["parcel_identifier"]);
  assert.equal((await p.run()).stage, "unchanged");
  await p.seed("100", "100=second");
  await p.seed("200", "200=new");
  const next = await p.run();
  assert.equal(next.stage, "published", next.error);
  assert.equal(next.activePin, COMMIT_A, "the version of the rows");
  assert.deepEqual(p.inputs, [["100=first"], ["100=second", "200=new"]]);
  assert.equal(await p.car(), "100=second,200=new");
  assert.match(p.atlas.proposals.at(-1)!.body, new RegExp(COMMIT_B));
  assert.doesNotMatch(p.atlas.proposals.at(-1)!.body, new RegExp(COMMIT_A));
});

test("outputs of a new source join the group while the list keeps its name", async (t) => {
  const p = await makePublisher(t);
  await p.seed("100", "100=first");
  const first = await p.run();
  p.atlas.setPrStatus(first.pending!.pr, "merged");
  await p.run();
  const { report } = p;
  Object.assign(report.sources, { more: { ...report.sources.assessor } });
  Object.assign(report.datasets, { more: { sources: ["more"] } });
  report.transforms.more = { dataset: "more" };
  report.publications.County.push("more");
  await p.newScripts(COMMIT_B, ["parcel_identifier"]);
  await p.seed("200", "200=new", undefined, "more");
  const next = await p.run();
  assert.equal(next.stage, "published", next.error);
  assert.equal(next.activePin, COMMIT_A);
  assert.equal(await p.car(), "100=first,200=new");
});

test("a run that began before the new scripts leaves their outputs to the next", async (t) => {
  const p = await makePublisher(t);
  await p.seed("100", "100=first");
  await p.run();
  const { status } = p.atlas.atlas;
  p.atlas.atlas.status = async () => {
    p.atlas.atlas.status = status;
    await p.newScripts(COMMIT_B, ["parcel_identifier"]);
    await p.seed("200", "200=new");
    return "open";
  };
  assert.equal((await p.run()).counts.ingestedWorks, 1);
  const next = await p.run();
  assert.equal(next.stage, "published", next.error);
  assert.deepEqual(p.inputs[1], ["200=new"]);
  assert.match(p.atlas.proposals.at(-1)!.body, new RegExp(COMMIT_B));
});

test("rolling back a pin cannot replay a retired change over a newer confirmed CAR", async (t) => {
  const { seed, run, atlas, repin, uploads } = await makePublisher(t);
  const stored = await seed("100", "100=first");
  const first = await run();
  atlas.setPrStatus(first.pending!.pr, "merged");
  await run();
  await assert.rejects(stat(stored), { code: "ENOENT" });
  await repin(COMMIT_B, ["parcel_identifier"]);
  await seed("100", "100=second");
  const next = await run();
  atlas.setPrStatus(next.pending!.pr, "merged");
  await run();
  await repin(COMMIT_A, ["parcel_identifier"]);
  // The newest output stays the current one, whichever version made it.
  const result = await run();
  assert.equal(result.stage, "unchanged", result.error);
  assert.equal(result.activePin, COMMIT_A);

  // A changed output whose ZIP is gone stops publication, not just itself.
  await rm(await seed("100", "100=third"));
  const missing = await run();
  assert.equal(missing.stage, "blocked", missing.error);
  assert.match(missing.error!, /restore/i);
  assert.equal(missing.nextRetryAt, undefined);
  assert.equal(uploads.length, 4);
});

test("changing an identifier or turning off incremental publication after a merge cannot discard the baseline", async (t) => {
  const { seed, run, atlas, uploads, repin } = await makePublisher(t);
  const stored = await seed("100", "100=original");
  const first = await run();
  atlas.setPrStatus(first.pending!.pr, "merged");
  await run();
  await assert.rejects(stat(stored), { code: "ENOENT" });
  await repin(COMMIT_B, ["other"]);
  await seed("200", "200=new");
  assert.match((await run()).error!, /CAR identity/);
  await repin("c".repeat(40));
  assert.match((await run()).error!, /CAR identity/);
  assert.equal(uploads.length, 2);
});

test("a successful publication discards the input copies and table workspace but retains the CAR", async (t) => {
  const { seed, run, dir, validations } = await makePublisher(t);
  await seed("100", "100=one");
  const ready = await run();
  assert.equal(ready.stage, "published", ready.error);
  assert.deepEqual(validations, [join(dir, "out", "pinal-county.car")]);
  assert.ok((await stat(join(dir, "out", "pinal-county.car"))).isFile());
  for (const path of ["out/inputs.tsv", "out/tables", "out/hashed"])
    await assert.rejects(stat(join(dir, path)), { code: "ENOENT" });
});

// No disk has this much to spare, so every build and download is refused.
const RESERVE_GB = 100000;
const noSpace = {
  garbageCollection: {
    enabled: true,
    dryRun: false,
    retention: { previousCarDays: 3 },
    diskPressure: { enabled: true, criticalWatermarkGB: RESERVE_GB },
  },
};

test("a retry runs under the schedule it failed under, and a changed one decides anew", async (t) => {
  const { seed, h, cfg, faults, inputs } = await makePublisher(t);
  const nudge = async () => {
    await h.invoke("SharedPublisher", "04021~county", "nudge", {});
    return h.invoke<SharedPublisherStatus>(
      "SharedPublisher",
      "04021~county",
      "status",
      {},
    );
  };
  const publish = cfg.counties.pinal.publish!;
  const hourly = publish.schedule;
  await seed("100", "100=one");
  await nudge();
  faults.crashAt = "hash";
  let builds = 0;
  faults.before = async (command) => {
    if (command === "hash") builds++;
  };
  h.advanceClock(3600_000);
  const failed = await nudge();
  assert.equal(failed.stage, "failed");
  const wait = failed.nextRetryAt! - failed.updatedAt!;
  assert.ok(wait < 3600_000);
  h.advanceClock(wait);
  const again = await nudge();
  assert.equal(again.stage, "failed");
  assert.equal(builds, 2, "the schedule is the same");
  assert.ok(again.nextRetryAt! < again.updatedAt! + 2 * 3600_000);

  publish.schedule = { ...hourly!, cron: "0 0 1 1 *" } as typeof hourly;
  h.advanceClock(2 * 3600_000);
  const held = await nudge();
  assert.equal(builds, 2, "on hold");
  assert.equal(held.nextRetryAt, undefined);

  publish.schedule = hourly;
  delete faults.crashAt;
  assert.equal((await nudge()).stage, "published");
  assert.deepEqual(inputs, [["100=one"]]);
});

for (const step of ["hash", "hash+", "export-tables"])
  test(`a build refused for lack of space at ${step} keeps every record and succeeds in the next hourly run`, async (t) => {
    const { dir, seed, run, h, atlas, faults, inputs, uploads, mined } =
      await makePublisher(t);
    if (step !== "hash") {
      await seed("100", "100=one");
      atlas.setPrStatus((await run()).pending!.pr, "merged");
      await run();
    }
    const zip = await seed("200", "200=two");
    const files = async () =>
      Promise.all(
        (await carNames(dir)).map(async (cid) => [
          cid,
          await readCar(dir, cid),
        ]),
      );
    const nudge = async () => {
      await h.invoke("SharedPublisher", "04021~county", "nudge", {});
      return h.invoke<SharedPublisherStatus>(
        "SharedPublisher",
        "04021~county",
        "status",
        {},
      );
    };
    await mkdir(join(dir, "cars"), { recursive: true });
    let before = await files();
    const uploaded = uploads.length;
    // Arms the schedule of a new group. Then a retry is due, and finds no space.
    await nudge();
    faults.crashAt = step;
    h.advanceClock(3600_000);
    assert.ok((await nudge()).nextRetryAt);
    // By the time of its tables the new CAR has replaced the ZIP.
    const isBuilt = step === "export-tables";
    if (isBuilt) {
      before = await files();
      assert.ok(before.some(([, text]) => text === "100=one,200=two"));
    }
    assert.equal(existsSync(zip), !isBuilt);
    const built = inputs.length;
    delete faults.crashAt;
    faults.fullAt = step;
    h.advanceClock(3600_000);
    h.sent.length = 0;
    const refused = await nudge();
    assert.equal(refused.stage, "blocked");
    assert.equal(refused.error, NO_ROOM);
    assert.equal(refused.nextRetryAt, undefined);
    assert.deepEqual(await files(), before);
    assert.equal(existsSync(zip), !isBuilt);
    assert.equal((await mined())!.records, step === "hash" ? 1 : 2);
    // What the build wrote itself would only take more of the space.
    assert.ok(!existsSync(join(dir, "out")));

    // It waits for the schedule, whatever the fleet sends until then.
    assert.deepEqual(h.sent, []);
    const tries = inputs.length;
    delete faults.fullAt;
    h.advanceClock(60_000);
    assert.equal((await nudge()).stage, "blocked");
    assert.equal(inputs.length, tries);
    h.advanceClock(3600_000);
    const next = await nudge();
    assert.equal(next.stage, "published", next.error);
    assert.equal(
      await readCar(dir, next.pending!.cid),
      step === "hash" ? "200=two" : "100=one,200=two",
    );
    assert.equal(uploads.length, uploaded + 2);
    assert.equal(inputs.length, isBuilt ? built : built + 1);
  });

const fixtures = process.env.ELEPHANT_CLI_FIXTURES;
const binary = process.env.ELEPHANT_CLI_INCREMENTAL;
test(
  "real CLI rebuilds a published group from a verified CAR and replacement ZIP without the old input",
  { skip: !fixtures || !binary },
  async (t) => {
    const root = await tmpRoot(t, "real-car-");
    const cache = join(root, ".elephant-cli", "cli-configurations", COMMIT_A);
    const county = join(cache, "states", "AZ", "Pinal");
    for (const path of ["sources/assessor/prepare", "transforms/property"]) {
      await mkdir(join(county, path), { recursive: true });
      await writeFile(join(county, path, "handler.js"), "// plan only");
    }
    await writeFile(join(cache, ".complete"), COMMIT_A);
    await writeFile(join(cache, ".cache-version"), "2");
    await writeFile(
      join(county, "manifest.yaml"),
      `version: 1
sources:
  assessor: {mode: direct, host: assessor.example.org}
datasets:
  parcels: {sources: [assessor]}
transforms:
  property: {dataset: parcels}
publications:
  Property Management: [property]
publication_identities:
  Property Management: [parcel_identifier]
`,
    );
    const cfg = readConfig(`nodeId: studio
storage: {provider: filesystem, root: ${root}}
counties:
  pinal:
    owner: studio
    state: AZ
    hosts: [assessor.example.org]
    dataGroups: [Property Management]
    sources: {assessor: {list: /tmp/pinal.csv}}
`).counties.pinal;
    assert.ok(isSharedInputCounty(cfg));
    const client = elephantCli(binary!);
    const cli: Cli = (args, timeout, env) =>
      client(args, timeout, {
        ...env,
        HOME: root,
        ELEPHANT_CLI_CONFIGURATIONS: "",
        ELEPHANT_CLI_CONFIGURATIONS_REF: COMMIT_A,
        ELEPHANT_OFFLINE: "1",
        ELEPHANT_SCHEMA_CACHE_DIR: join(fixtures!, "lexicon"),
      });
    const plan = await planCounty(cli, "pinal", cfg);
    assert.equal(plan.configCommit, COMMIT_A);
    const identity = plan.publicationIdentities?.["Property Management"];
    assert.deepEqual(identity, ["parcel_identifier"]);
    const run = async (
      pass: string,
      records: Record<string, string>,
      base?: CarBase,
    ) => {
      const outDir = join(root, pass, "out");
      const list = join(outDir, "inputs.tsv");
      await mkdir(outDir, { recursive: true });
      const dir = join(fixtures!, "validate", "clean");
      for (const [id, company] of Object.entries(records)) {
        const zip = new AdmZip();
        for (const name of await readdir(dir)) {
          const text = (await readFile(join(dir, name), "utf8"))
            .replaceAll("12345", id)
            .replaceAll("Acme Property Management LLC", company);
          zip.addFile(name, Buffer.from(text));
        }
        const path = join(root, pass, id, "output.zip");
        await mkdir(dirname(path));
        zip.writeZip(path);
        await appendFile(list, `${id}.zip\t${path}\n`);
      }
      const target = {
        cli,
        outDir,
        state: "AZ",
        county: "pinal",
        fips: "04021",
        groupKey: "property_management",
        page: null,
      };
      const built = await buildGroupCar({
        ...target,
        list,
        incremental: { identity, base },
      });
      return { ...built, ...(await exportGroupCar({ ...target, ...built })) };
    };
    const first = await run("first", { "12345": "A LLC", "12346": "B LLC" });
    const cid = first.cid;
    await cacheCandidate(root, first.car, cid, cli);
    await rm(join(root, "first"), { recursive: true });
    const path = await requireBaseline(root, cid, cli, undefined, {
      fetch: async () => {
        throw Error("Unexpected network access");
      },
    });
    const original = await readFile(path);
    await assert.rejects(
      cli(["validate", join(root, "absent.car"), "--expected-root", cid]),
      /could not run/,
    );
    await writeFile(path, "bad");
    await requireBaseline(root, cid, cli, undefined, {
      fetch: async () => new Response(original),
    });
    assert.deepEqual(await readFile(path), original);
    const base = { path, cid, rebuilt: { records: 2, changes: 2 } };
    const changed = await run(
      "next",
      { "12345": "C LLC", "12347": "D LLC" },
      base,
    );
    assert.equal(changed.records, 3);
    assert.partialDeepStrictEqual(changed.delta, {
      total: 3,
      added: 1,
      updated: 1,
      unchanged: 0,
      preserved: 1,
      duplicates: 0,
    });
    const full = await run("clean", {
      "12345": "C LLC",
      "12346": "B LLC",
      "12347": "D LLC",
    });
    assert.equal(changed.entry.cid, full.entry.cid);
    assert.equal(changed.entry.tables, full.entry.tables);
    await assert.rejects(
      run(
        "short",
        { "12347": "D LLC" },
        { ...base, rebuilt: { records: 3, changes: 1 } },
      ),
      /accounts for 3 of 4 records/,
    );
    await assert.rejects(
      run("unseen", { "12347": "D LLC" }, base),
      /took 1 of 2 changed records/,
    );
    await assert.rejects(
      run("wrong", { "12345": "E LLC" }, { ...base, cid: changed.cid }),
    );
  },
);

test("an update delivered under another source key replaces by CAR identity and reports actual records", async (t) => {
  const { seed, run, atlas, dir } = await makePublisher(t);
  await seed("old-row", "100=one");
  const first = await run();
  atlas.setPrStatus(first.pending!.pr, "merged");
  await seed("changed-row", "100=two");
  const next = await run();
  assert.equal(next.stage, "published", next.error);
  assert.equal(
    await readFile(join(dir, "out", "pinal-county.car"), "utf8"),
    "100=two",
  );
  assert.match(atlas.proposals[1].title, /1 records/);
  assert.match(atlas.proposals[1].body, /0 added, 1 updated/);
  assert.equal(next.lastBuild?.records, 1);
});

test("GC dry-run leaves published ZIPs and disposable files intact and can retry on next unchanged pass", async (t) => {
  const { cfg, seed, run, atlas, dir } = await makePublisher(t);
  Object.assign(cfg, {
    garbageCollection: {
      enabled: true,
      dryRun: true,
      diskPressure: { enabled: true, criticalWatermarkGB: 10 },
    },
  });
  const stored = await seed("100", "100=one");
  const first = await run();
  assert.equal(first.stage, "published", first.error);
  atlas.setPrStatus(first.pending!.pr, "merged");
  assert.equal((await run()).stage, "unchanged");
  assert.ok((await stat(stored)).isFile());
  assert.ok((await stat(join(dir, "out", "tables"))).isDirectory());
  Reflect.deleteProperty(cfg, "garbageCollection");
  assert.equal((await run()).stage, "unchanged");
  await assert.rejects(stat(stored), { code: "ENOENT" });
});

test("a replacement staged before reconciliation cannot strand the prior published ZIP", async (t) => {
  const { seed, run, atlas, car } = await makePublisher(t);
  const previous = await seed("same", "100=before");
  const first = await run();
  atlas.setPrStatus(first.pending!.pr, "merged");
  const updated = await seed("same", "100=after");
  const latest = await run();
  assert.equal(latest.stage, "published", latest.error);
  await assert.rejects(stat(previous), { code: "ENOENT" });
  assert.ok(!existsSync(updated));
  assert.equal(await car(), "100=after");
});

test("an invalid published ZIP cannot be silently deleted during baseline promotion", async (t) => {
  const { cfg, seed, run, atlas } = await makePublisher(t);
  keepZips(cfg);
  const stored = await seed("100", "100=old");
  const first = await run();
  Reflect.deleteProperty(cfg, "garbageCollection");
  atlas.setPrStatus(first.pending!.pr, "merged");
  await writeFile(stored, "altered");
  const result = await run();
  assert.equal(result.stage, "failed");
  assert.match(result.error!, /integrity/);
  assert.equal(await readFile(stored, "utf8"), "altered");
});

test("CAR publication aborts if the live Atlas baseline changes during upload", async (t) => {
  const { seed, run, atlas, uploads } = await makePublisher(t);
  await seed("100", "100=one");
  const first = await run();
  atlas.setPrStatus(first.pending!.pr, "merged");
  await run();
  await seed("200", "200=two");
  const page = atlas.atlas.page;
  atlas.atlas.page = async (...args) => {
    const value = await page(...args);
    if (uploads.length > 2 && value) value.groups.county.cid = "unrelated";
    return value;
  };
  const next = await run();
  assert.equal(next.stage, "blocked");
  assert.equal(atlas.proposals.length, 1);
});

test("an unexpected slot replacement in the catalog cannot authorize deleting an unrelated ZIP", async (t) => {
  const { cfg, seed, run, atlas, dir } = await makePublisher(t);
  keepZips(cfg);
  const original = await seed("100", "100=one");
  const first = await run();
  Reflect.deleteProperty(cfg, "garbageCollection");
  atlas.setPrStatus(first.pending!.pr, "merged");
  const db = new DatabaseSync(join(dir, "catalog.sqlite"));
  try {
    db.exec("UPDATE works SET archive_bytes = archive_bytes + 1");
  } finally {
    db.close();
  }
  const result = await run();
  assert.equal(result.stage, "blocked");
  assert.match(result.error!, /snapshot/i);
  assert.ok((await stat(original)).isFile());
});

test("an existing Atlas group supplies the first baseline when adoption is authorized", async (t) => {
  const { atlas, cfg, dir, seed, run } = await makePublisher(t);
  const prior = "100=existing";
  const cid = "bagu" + sha256(prior).slice(0, 16);
  const publish = cfg.counties.pinal.publish!;
  publish.carBaseline = { gateway: "https://127.0.0.1:1" };
  atlas.pages.set("counties/AZ/pinal.json", {
    county: "pinal",
    state: "AZ",
    fips: "04021",
    groups: { county: { cid, schema: "schema", tables: "tables" } },
  });
  await mkdir(join(dir, "cars"), { recursive: true });
  await writeFile(join(dir, "cars", cid + ".car"), prior);
  await seed("200", "200=new");
  publish.allowReplace = false;
  assert.equal((await run()).stage, "blocked");
  publish.allowReplace = true;
  const proposed = await run();
  assert.equal(proposed.stage, "published", proposed.error);
  assert.equal(
    await readFile(join(dir, "out", "pinal-county.car"), "utf8"),
    "100=existing,200=new",
  );
});

test("a paused group needs no CAR, and goes on from the restored one", async (t) => {
  const { atlas, cfg, car, dir, inputs, seed, run } = await makePublisher(t);
  const publish = cfg.counties.pinal.publish!;
  publish.carBaseline = { gateway: "https://127.0.0.1:1" };
  await seed("200", "200=first");
  const first = await run();
  assert.equal(first.stage, "published", first.error);

  const cars = join(dir, "cars");
  const away = join(dir, "..", "away");
  await rename(cars, away);
  await rm(join(dir, "out"), { recursive: true });
  await seed("300", "300=later");
  publish.pausedGroups = ["County"];
  const builds = inputs.length;
  const paused = await run();
  assert.equal(paused.stage, "published", paused.error);
  // This one had begun, and waited for another build during the change.
  delete publish.pausedGroups;
  const page = atlas.atlas.page;
  atlas.atlas.page = async (...args) => {
    publish.pausedGroups = ["County"];
    return page(...args);
  };
  assert.equal((await run()).error, undefined);
  atlas.atlas.page = page;
  assert.equal(inputs.length, builds);
  assert.equal(atlas.proposals.length, 1);
  assert.deepEqual(existsSync(cars) ? await readdir(cars) : [], []);

  await rename(away, cars);
  delete publish.pausedGroups;
  const second = await run();
  assert.equal(second.stage, "published", second.error);
  assert.equal(await car(), "200=first,300=later");
});

test("a group named for replacement is replaced without its records, and only that exact CID", async (t) => {
  const { atlas, cfg, car, dir, inputs, seed, run } = await makePublisher(t);
  const publish = cfg.counties.pinal.publish!;
  publish.carBaseline = { gateway: "https://127.0.0.1:1" };
  const list = (cid: string) =>
    atlas.pages.set("counties/AZ/pinal.json", {
      county: "pinal",
      state: "AZ",
      fips: "04021",
      groups: { county: { cid, schema: "schema", tables: "tables" } },
    });
  list("bagunewer");
  await seed("200", "200=new");
  publish.replaceGroups = { County: "baguold" };
  for (const allowReplace of [false, true]) {
    publish.allowReplace = allowReplace;
    const refused = await run();
    assert.equal(refused.stage, "blocked");
    assert.match(refused.error!, /lists bagunewer.*names baguold/);
  }
  publish.allowReplace = false;
  assert.deepEqual(inputs, []);

  list("baguold");
  // The operator withdraws the setting during the last look at Atlas.
  const page = atlas.atlas.page;
  let reads = 0;
  atlas.atlas.page = async (...args) => {
    if (++reads === 2) delete publish.replaceGroups;
    return page(...args);
  };
  await run();
  assert.equal(reads, 2);
  assert.equal(atlas.proposals.length, 0);
  atlas.atlas.page = page;
  publish.replaceGroups = { County: "baguold" };

  const first = await run();
  assert.equal(first.stage, "published", first.error);
  assert.equal(await car(), "200=new");
  assert.match(atlas.proposals.at(-1)!.body, /replaces \| `baguold`/);
  assert.equal(atlas.proposals.at(-1)!.replaces, "baguold");

  // The proposal is still open, so Atlas still lists the old group.
  await seed("300", "300=later");
  const second = await run();
  assert.equal(second.stage, "published", second.error);
  assert.equal(await car(), "200=new,300=later");

  // This CAR lacks the old records, so only the exact name lets it replace them.
  delete publish.replaceGroups;
  publish.allowReplace = true;
  await seed("400", "400=last");
  const unnamed = await run();
  assert.equal(unnamed.stage, "blocked");
  assert.match(unnamed.error!, /records are not in this node's newest CAR/);

  publish.replaceGroups = { County: "baguold" };
  publish.allowReplace = false;
  const third = await run();
  assert.equal(third.stage, "published", third.error);
  atlas.setPrStatus(third.pending!.pr, "merged");
  await seed("500", "500=after");
  const after = await run();
  assert.equal(after.stage, "published", after.error);
  assert.equal(
    await readCar(dir, after.pending!.cid),
    "200=new,300=later,400=last,500=after",
  );
});

test("retiring old CARs waits for verification of the current Atlas root even on idle passes", async (t) => {
  const { seed, run, atlas, dir, cfg } = await makePublisher(t);
  cfg.counties.pinal.publish!.carBaseline = { gateway: "https://127.0.0.1:1" };
  await seed("100", "100=one");
  const first = await run();
  atlas.setPrStatus(first.pending!.pr, "merged");
  assert.equal((await run()).stage, "unchanged");
  const cars = join(dir, "cars");
  const old = join(cars, "prior.car");
  await writeFile(old, "older");
  await writeFile(join(cars, ".retired.json"), JSON.stringify({ prior: 0 }));
  await writeFile(join(cars, first.pending!.cid + ".car"), "corrupt");
  await run();
  assert.ok((await stat(old)).isFile());
  await writeFile(join(cars, first.pending!.cid + ".car"), "100=one");
  assert.equal((await run()).stage, "unchanged");
  await assert.rejects(stat(old), { code: "ENOENT" });
});

test("a confirmed output from before CAR caching is verified and reused without a gateway", async (t) => {
  const { seed, run, atlas, dir, cfg } = await makePublisher(t);
  cfg.counties.pinal.publish!.carBaseline = { gateway: "https://127.0.0.1:1" };
  await seed("100", "100=one");
  const first = await run();
  atlas.setPrStatus(first.pending!.pr, "merged");
  await rm(join(dir, "cars"), { recursive: true });
  const db = new DatabaseSync(join(dir, "catalog.sqlite"));
  try {
    db.exec("DROP TABLE car_builds");
  } finally {
    db.close();
  }
  await seed("200", "200=added");
  const next = await run();
  assert.equal(next.stage, "published", next.error);
  assert.equal(
    await readFile(join(dir, "out", "pinal-county.car"), "utf8"),
    "100=one,200=added",
  );
  assert.equal(
    await readFile(join(dir, "cars", first.pending!.cid + ".car"), "utf8"),
    "100=one",
  );
});

/** A group an older node published with full builds and kept no CAR of. */
async function publishedWithoutCar(
  t: TestContext,
  records: Record<string, string>,
) {
  const p = await makePublisher(t);
  await p.repin(COMMIT_B);
  const zips: Record<string, string> = {};
  for (const [key, payload] of Object.entries(records))
    zips[key] = await p.seed(key, payload);
  const first = await p.run();
  assert.equal(first.stage, "published", first.error);
  p.atlas.setPrStatus(first.pending!.pr, "merged");
  assert.equal((await p.run()).stage, "unchanged");
  await rm(join(p.dir, "out"), { recursive: true });
  await assert.rejects(stat(join(p.dir, "cars")), { code: "ENOENT" });
  const db = new DatabaseSync(join(p.dir, "catalog.sqlite"));
  try {
    db.exec("DROP TABLE IF EXISTS replaced_works");
  } finally {
    db.close();
  }
  await p.repin("c".repeat(40), ["parcel_identifier"]);
  p.cfg.counties.pinal.publish!.carBaseline = {
    gateway: "https://127.0.0.1:1",
  };
  p.inputs.length = 0;
  return { ...p, zips, liveCid: first.pending!.cid };
}

test("a published CAR that is gone is rebuilt from the published ZIPs, and later passes are incremental", async (t) => {
  const { seed, run, atlas, inputs, car, zips, dir, liveCid } =
    await publishedWithoutCar(t, { a: "100=one", b: "101=two", c: "102=six" });
  await seed("a", "100=changed");
  // The same parcel from another source, and a parcel with a new number.
  await seed("bulk-b", "101=bulk");
  await seed("c", "103=six");
  const next = await run();
  assert.equal(next.stage, "published", next.error);
  assert.equal(await car(), "100=changed,101=bulk,102=six,103=six");
  assert.deepEqual(inputs[0], ["100=one", "101=two", "102=six"]);
  assert.deepEqual(inputs[1], ["100=changed", "101=bulk", "103=six"]);
  assert.ok((await stat(join(dir, "cars", liveCid + ".car"))).isFile());
  // Also those that a newer version has replaced.
  for (const zip of Object.values(zips)) assert.ok(!existsSync(zip));

  atlas.setPrStatus(next.pending!.pr, "merged");
  await seed("d", "200=new");
  const later = await run();
  assert.equal(later.stage, "published", later.error);
  assert.equal(await car(), "100=changed,101=bulk,102=six,103=six,200=new");
  assert.deepEqual(inputs.slice(2), [["200=new"]]);
});

for (const [what, damage] of [
  ["missing", (zip: string) => rm(zip)],
  ["damaged", (zip: string) => writeFile(zip, "101=bad")],
] as const)
  test(`one ${what} published ZIP leaves the published CAR to the gateway`, async (t) => {
    const { seed, run, inputs, uploads, zips, dir } = await publishedWithoutCar(
      t,
      { a: "100=one", b: "101=two" },
    );
    await damage(zips.b);
    await seed("d", "200=new");
    const next = await run();
    assert.equal(next.stage, "failed");
    assert.match(next.error!, /fetch failed/);
    assert.deepEqual(inputs, []);
    assert.equal(uploads.length, 2);
    assert.deepEqual(await readdir(join(dir, "cars")), []);
    assert.ok((await stat(zips.a)).isFile());
  });

for (const hasCar of [true, false])
  test(`a group that gets its first record key is rebuilt once without new records ${hasCar ? "from its CAR" : "from its ZIPs"}`, async (t) => {
    const { seed, run, atlas, inputs, zips, dir, liveCid } =
      await publishedWithoutCar(t, { a: "100=one", b: "101=two" });
    if (hasCar) {
      await mkdir(join(dir, "out"), { recursive: true });
      await writeFile(join(dir, "out", "pinal-county.car"), "100=one,101=two");
    }
    const proposals = atlas.proposals.length;
    const s = await run();
    assert.equal(s.stage, "unchanged", s.error);
    assert.equal(s.last!.cid, liveCid);
    const all = ["100=one", "101=two"];
    assert.deepEqual(inputs, hasCar ? [all] : [all, all]);
    for (const zip of Object.values(zips)) assert.ok(!existsSync(zip));
    assert.equal(await readCar(dir, liveCid), "100=one,101=two");

    assert.equal((await run()).stage, "unchanged");
    assert.equal(inputs.length, hasCar ? 1 : 2);
    // The same records have the same CID here, so there is nothing to propose.
    assert.equal(atlas.proposals.length, proposals);

    await seed("c", "200=new");
    const next = await run();
    assert.equal(next.stage, "published", next.error);
    assert.deepEqual(inputs.at(-1), ["200=new"]);
    assert.equal(
      await readCar(dir, next.pending!.cid),
      "100=one,101=two,200=new",
    );
  });

test("the first build with a record key is proposed once if its CID differs", async (t) => {
  const { run, atlas, inputs, zips, dir, faults, liveCid } =
    await publishedWithoutCar(t, { a: "100=one", b: "101=two" });
  faults.reversed = true;
  const proposals = atlas.proposals.length;
  const s = await run();
  assert.equal(s.stage, "published", s.error);
  assert.notEqual(s.pending!.cid, liveCid);
  assert.equal(await readCar(dir, s.pending!.cid), "101=two,100=one");
  assert.equal(atlas.proposals.length, proposals + 1);
  for (const zip of Object.values(zips)) assert.ok(!existsSync(zip));
  const builds = inputs.length;
  assert.equal((await run()).stage, "unchanged");
  atlas.setPrStatus(s.pending!.pr, "merged");
  const merged = await run();
  assert.equal(merged.stage, "unchanged", merged.error);
  assert.equal(merged.last!.cid, s.pending!.cid);
  assert.equal(inputs.length, builds);
  assert.equal(atlas.proposals.length, proposals + 1);
});

test("a first record key that two published records share deletes nothing", async (t) => {
  const { run, zips, atlas } = await publishedWithoutCar(t, {
    a: "100=one",
    b: "100=two",
  });
  const proposals = atlas.proposals.length;
  for (let i = 0; i < 2; i++) {
    const s = await run();
    assert.equal(s.stage, "failed");
    assert.match(s.error!, /duplicate identity/);
    for (const zip of Object.values(zips)) assert.ok(existsSync(zip));
  }
  assert.equal(atlas.proposals.length, proposals);
});

test("the first build with a record key keeps the ZIPs if it cannot finish or nothing may be deleted", async (t) => {
  const { cfg, run, zips, inputs, faults, dir } = await publishedWithoutCar(t, {
    a: "100=one",
    b: "101=two",
  });
  await mkdir(join(dir, "out"), { recursive: true });
  await writeFile(join(dir, "out", "pinal-county.car"), "100=one,101=two");
  const kept = () => Object.values(zips).every((zip) => existsSync(zip));
  keepZips(cfg);
  assert.equal((await run()).stage, "unchanged");
  assert.deepEqual(inputs, []);
  Reflect.deleteProperty(cfg, "garbageCollection");
  faults.fullAt = "hash+";
  assert.match((await run()).error!, /Insufficient disk space/);
  assert.ok(kept());
  delete faults.fullAt;
  faults.empty = "101=two";
  const short = await run();
  assert.equal(short.stage, "blocked", short.error);
  assert.match(short.error!, /took 1 of 2/);
  assert.ok(kept());
  delete faults.empty;
  const s = await run();
  assert.equal(s.stage, "unchanged", s.error);
  assert.ok(!Object.values(zips).some((zip) => existsSync(zip)));
  assert.equal(await readCar(dir, s.last!.cid), "100=one,101=two");
});

test("the first build with a record key takes a record whose ZIP is lost from the CAR", async (t) => {
  const { run, zips, dir, liveCid } = await publishedWithoutCar(t, {
    a: "100=one",
    b: "101=two",
  });
  await mkdir(join(dir, "out"), { recursive: true });
  await writeFile(join(dir, "out", "pinal-county.car"), "100=one,101=two");
  await rm(zips.b);
  const s = await run();
  assert.equal(s.stage, "unchanged", s.error);
  assert.equal(await readCar(dir, liveCid), "100=one,101=two");
  assert.ok(!existsSync(zips.a));
});

for (const all of [false, true])
  test(`the first build with a record key keeps ${all ? "only damaged ZIPs and does nothing" : "a damaged ZIP and takes its record from the CAR"}`, async (t) => {
    const { run, zips, dir, inputs, liveCid } = await publishedWithoutCar(t, {
      a: "100=one",
      b: "101=two",
    });
    await mkdir(join(dir, "out"), { recursive: true });
    await writeFile(join(dir, "out", "pinal-county.car"), "100=one,101=two");
    await writeFile(zips.b, "101=bad");
    if (all) await writeFile(zips.a, "100=bad");
    for (let i = 0; i < 2; i++) {
      const s = await run();
      assert.equal(s.stage, "unchanged", s.error);
      assert.equal(s.last!.cid, liveCid);
    }
    assert.deepEqual(inputs, all ? [] : [["100=one"]]);
    assert.equal(await readCar(dir, liveCid), "100=one,101=two");
    assert.equal(existsSync(zips.a), all);
    assert.equal(await readFile(zips.b, "utf8"), "101=bad");
  });

for (const what of ["missing", "damaged"] as const)
  test(`no CAR is downloaded for a first record key alone (one ZIP ${what})`, async (t) => {
    const { seed, run, zips, inputs } = await publishedWithoutCar(t, {
      a: "100=one",
      b: "101=two",
    });
    if (what === "missing") await rm(zips.b);
    else await writeFile(zips.b, "101=bad");
    for (let i = 0; i < 2; i++) {
      const s = await run();
      assert.equal(s.stage, "unchanged", s.error);
    }
    assert.deepEqual(inputs, []);
    assert.ok(existsSync(zips.a));
    // New records do need it.
    await seed("c", "200=new");
    assert.match((await run()).error!, /fetch failed/);
  });

test("a CAR of the old mortgage publisher is not downloaded without new records", async (t) => {
  const { run, inputs } = await adoptedPublication(
    t,
    [],
    async (root, cid) => {
      const old = join(root, "publish", "pinal");
      await mkdir(join(old, "loans", "2026-01-02-1"), { recursive: true });
      await writeFile(
        join(old, "loans", "2026-01-02-1", "transformed.zip"),
        "1=loan",
      );
      await writeFile(
        join(old, "last.json"),
        JSON.stringify({ cid, keys: ["2026-01-02-1", "2026-01-02-2"] }),
      );
    },
    "Mortgage",
  );
  const s = await run();
  assert.equal(s.stage, "unchanged", s.error);
  assert.deepEqual(inputs, []);
});

test("a catalog that lost a published record rebuilds nothing", async (t) => {
  const { seed, run, inputs, dir } = await publishedWithoutCar(t, {
    a: "100=one",
    b: "101=two",
  });
  const db = new DatabaseSync(join(dir, "catalog.sqlite"));
  try {
    db.exec(
      "DELETE FROM slots WHERE slot_id = (SELECT MAX(slot_id) FROM slots)",
    );
  } finally {
    db.close();
  }
  await seed("d", "200=new");
  assert.match((await run()).error!, /fetch failed/);
  assert.deepEqual(inputs, []);
});

test("a rebuilt CAR that is short of a record is not published and deletes nothing", async (t) => {
  const { seed, run, uploads, atlas, zips, dir, liveCid, faults } =
    await publishedWithoutCar(t, { a: "100=one", b: "101=two" });
  const added = [await seed("a", "100=changed"), await seed("d", "200=new")];
  const cars = async () =>
    (await readdir(join(dir, "cars"))).filter((f) => f.endsWith(".car"));
  for (const [fault, record, error] of [
    ["skip", "200=new", /took 1 of 2 changed records/],
    ["empty", "200=new", /took 1 of 2 changed records/],
    ["protect", "100=changed", /leaves out 1 changed records/],
    ["lose", "101", /accounts for 3 of 4 records/],
    ["lose", "200", /accounts for 3 of 4 records/],
  ] as const) {
    faults[fault] = record;
    const next = await run();
    delete faults[fault];
    assert.equal(next.stage, "blocked", next.error);
    assert.match(next.error!, error);
    assert.deepEqual(await cars(), []);
    // Every retry needs the space of the build that failed.
    assert.ok(!existsSync(join(dir, "rebuilt")));
  }
  assert.equal(uploads.length, 2);
  assert.equal(atlas.proposals.length, 1);
  for (const zip of [zips.a, zips.b, ...added])
    assert.ok((await stat(zip)).isFile());

  const next = await run();
  assert.equal(next.stage, "published", next.error);
  assert.deepEqual(
    (await cars()).toSorted(),
    [liveCid + ".car", next.pending!.cid + ".car"].toSorted(),
  );
});

test("a rebuild deletes the ZIPs it contains, whatever becomes of its proposal", async (t) => {
  const { seed, run, atlas, zips, car, inputs, dir } =
    await publishedWithoutCar(t, { a: "100=one", b: "101=two" });
  const added = await seed("d", "200=new");
  const next = await run();
  assert.equal(next.stage, "published", next.error);
  const all = [...Object.values(zips), added];
  for (const zip of all) assert.ok(!existsSync(zip));
  assert.equal((await run()).stage, "unchanged");
  atlas.setPrStatus(next.pending!.pr, "closed");
  const retry = await run();
  assert.equal(retry.stage, "published", retry.error);

  atlas.setPrStatus(retry.pending!.pr, "merged");
  assert.equal((await run()).stage, "unchanged");
  assert.ok(
    (await stat(join(dir, "cars", retry.pending!.cid + ".car"))).isFile(),
  );

  inputs.length = 0;
  await seed("e", "300=later");
  assert.equal((await run()).stage, "published");
  assert.equal(await car(), "100=one,101=two,200=new,300=later");
  assert.deepEqual(inputs, [["300=later"]]);
});

test("a change the CLI leaves out is blocked again on the next pass", async (t) => {
  const { seed, run, uploads, faults } = await publishedWithoutCar(t, {
    a: "100=one",
  });
  const changed = await seed("a", "100=changed");
  // The build equals the live CAR, which must not pass for a verified copy.
  faults.protect = "100=changed";
  for (let pass = 0; pass < 2; pass++) {
    const next = await run();
    assert.equal(next.stage, "blocked", next.error);
    assert.match(next.error!, /leaves out 1 changed records/);
  }
  assert.equal(uploads.length, 2);
  assert.ok((await stat(changed)).isFile());
});

test("a damaged changed ZIP is not published", async (t) => {
  const { seed, run, uploads } = await publishedWithoutCar(t, {
    a: "100=one",
  });
  await writeFile(await seed("d", "200=new"), "200=bad");
  assert.match((await run()).error!, /Damaged ZIP/);
  assert.equal(uploads.length, 2);
});

test("a replaced ZIP is deleted even if the configuration changed before the merge", async (t) => {
  const { seed, run, atlas, zips, repin } = await publishedWithoutCar(t, {
    a: "100=one",
  });
  const changed = await seed("a", "100=changed");
  const next = await run();
  assert.equal(next.stage, "published", next.error);
  await repin("d".repeat(40), ["parcel_identifier"]);
  atlas.setPrStatus(next.pending!.pr, "merged");
  assert.equal((await run()).stage, "unchanged");
  for (const zip of [zips.a, changed])
    await assert.rejects(stat(zip), { code: "ENOENT" });
});

test("a ZIP that a full build replaced stays, as no CAR since has its record", async (t) => {
  const { seed, run, atlas, repin, car } = await makePublisher(t);
  await repin(COMMIT_B);
  const dropped = await seed("a", "100=one");
  for (const payload of ["100=one", "101=one"]) {
    const replacing = await seed("a", payload);
    const full = await run();
    assert.equal(full.stage, "published", full.error);
    atlas.setPrStatus(full.pending!.pr, "merged");
    assert.equal((await run()).stage, "unchanged");
    assert.ok((await stat(replacing)).isFile());
  }
  await repin("c".repeat(40), ["parcel_identifier"]);
  await seed("d", "200=new");
  const next = await run();
  assert.equal(next.stage, "published", next.error);
  assert.equal(await car(), "101=one,200=new");
  atlas.setPrStatus(next.pending!.pr, "merged");
  assert.equal((await run()).stage, "unchanged");
  assert.ok((await stat(dropped)).isFile());
});

test("a published ZIP stays if the CAR that replaced it was built without it", async (t) => {
  const { seed, run, atlas, repin, car } = await makePublisher(t);
  await repin(COMMIT_B);
  await seed("a", "100=one");
  const first = await run();
  atlas.setPrStatus(first.pending!.pr, "merged");
  assert.equal((await run()).stage, "unchanged");
  const late = await seed("b", "200=two");
  const second = await run();
  assert.equal(second.stage, "published", second.error);
  await repin("c".repeat(40), ["parcel_identifier"]);
  await seed("b", "300=three");
  // The open proposal is merged while the node replaces it.
  const propose = atlas.atlas.propose!;
  atlas.atlas.propose = async (p) => {
    atlas.atlas.propose = propose;
    atlas.setPrStatus(second.pending!.pr, "merged");
    return propose(p);
  };
  await run();
  const next = await run();
  assert.equal(await car(), "100=one,300=three");
  atlas.setPrStatus(next.pending!.pr, "merged");
  assert.equal((await run()).stage, "unchanged");
  assert.ok((await stat(late)).isFile());
});

test("a damaged replaced ZIP stays and does not stop later publications", async (t) => {
  const { seed, run, atlas, zips } = await publishedWithoutCar(t, {
    a: "100=one",
  });
  await seed("a", "100=changed");
  const next = await run();
  assert.equal(next.stage, "published", next.error);
  await writeFile(zips.a, "100=bad");
  atlas.setPrStatus(next.pending!.pr, "merged");
  await seed("d", "200=new");
  const later = await run();
  assert.equal(later.stage, "published", later.error);
  assert.equal(await readFile(zips.a, "utf8"), "100=bad");
});

test("a replaced record that names another ZIP stops the cleanup", async (t) => {
  const { cfg, seed, run, atlas, dir } = await publishedWithoutCar(t, {
    a: "100=one",
  });
  keepZips(cfg);
  await seed("a", "100=changed");
  const next = await run();
  assert.equal(next.stage, "published", next.error);
  Reflect.deleteProperty(cfg, "garbageCollection");
  atlas.setPrStatus(next.pending!.pr, "merged");
  const db = new DatabaseSync(join(dir, "catalog.sqlite"));
  try {
    db.exec(`INSERT INTO replaced_works
      SELECT '${next.pending!.cid}', 'other', archive_sha256, archive_bytes, record_json FROM works LIMIT 1`);
  } finally {
    db.close();
  }
  assert.match((await run()).error!, /Inconsistent catalog work/);
});

test("a crash at any step leaves every record in its ZIP or in a checked CAR", async (t) => {
  const { cfg, seed, run, atlas, zips, dir, faults, inputs, hooks } =
    await publishedWithoutCar(t, { a: "100=one", b: "101=two" });
  hooks.onIpfs = () => true;
  const all = [...Object.values(zips), await seed("d", "200=new")];
  const content = "100=one,101=two,200=new";
  const left = () => all.filter((zip) => existsSync(zip)).length;
  const cached = async () => {
    const names = (await readdir(join(dir, "cars"))).filter(
      (name) => !name.startsWith(".tmp"),
    );
    const cars = names.map((name) => readFile(join(dir, "cars", name), "utf8"));
    return (await Promise.all(cars)).includes(content);
  };
  for (faults.crashAt of ["hash", "hash+", "validate"]) {
    assert.match((await run()).error!, /crash/, faults.crashAt);
    assert.equal(left(), 3, faults.crashAt);
    assert.ok(!existsSync(join(dir, "rebuilt")));
  }
  delete faults.crashAt;

  // The CAR is on disk, but the catalog does not name it yet.
  const db = new DatabaseSync(join(dir, "catalog.sqlite"));
  t.after(() => db.close());
  db.exec(`CREATE TRIGGER crash BEFORE UPDATE OF schema_version ON meta
    BEGIN SELECT RAISE(ABORT, 'crash'); END`);
  assert.match((await run()).error!, /crash/);
  assert.equal(left(), 3);
  assert.ok(await cached());
  db.exec("DROP TRIGGER crash");

  // The catalog names it. The node stops right before the deletions, and then
  // after them, before the catalog has noted them.
  Object.defineProperty(cfg, "garbageCollection", {
    configurable: true,
    get: () => {
      if (db.prepare("SELECT schema_version AS v FROM meta").get()!.v === 2)
        throw Error("crash");
      return undefined;
    },
  });
  assert.match((await run()).error!, /crash/);
  assert.equal(left(), 3);
  assert.ok(await cached());
  Reflect.deleteProperty(cfg, "garbageCollection");
  db.exec(`CREATE TRIGGER crash BEFORE UPDATE OF has_zip ON car_inputs
    BEGIN SELECT RAISE(ABORT, 'crash'); END`);
  assert.match((await run()).error!, /crash/);
  assert.equal(left(), 0);
  assert.ok(await cached());
  db.exec("DROP TRIGGER crash");
  inputs.length = 0;
  for (faults.crashAt of ["export-tables", "upload"]) {
    assert.match((await run()).error!, /crash/);
    assert.equal(left(), 0);
    assert.ok(await cached());
  }
  delete faults.crashAt;
  const propose = atlas.atlas.propose;
  atlas.atlas.propose = async () => {
    throw Error("crash");
  };
  assert.match((await run()).error!, /crash/);
  atlas.atlas.propose = propose;
  const next = await run();
  assert.equal(next.stage, "published", next.error);
  assert.deepEqual(inputs, []);
  assert.ok(await cached());
  assert.equal(
    await readFile(join(dir, "out", "pinal-county.car"), "utf8"),
    content,
  );
});

test("a rebuild refused for lack of space keeps the published ZIPs for the next try", async (t) => {
  const { seed, run, car, dir, faults, inputs, zips } =
    await publishedWithoutCar(t, { a: "100=one", b: "101=two" });
  await seed("d", "200=new");
  // First for the published CAR, then for the one with the change.
  for (const [step, built] of [
    ["hash", 0],
    ["hash+", 1],
  ] as const) {
    faults.fullAt = step;
    inputs.length = 0;
    const refused = await run();
    assert.equal(refused.stage, "blocked");
    assert.equal(refused.error, NO_ROOM);
    assert.equal(inputs.length, built);
    for (const zip of Object.values(zips)) assert.ok(existsSync(zip));
    assert.ok(!existsSync(join(dir, "rebuilt")));
  }
  delete faults.fullAt;
  const next = await run();
  assert.equal(next.stage, "published", next.error);
  assert.equal(await car(), "100=one,101=two,200=new");
});

test("a damaged CAR is rebuilt even when an older one is due for deletion", async (t) => {
  const { seed, run, dir, liveCid, car } = await publishedWithoutCar(t, {
    a: "100=one",
  });
  const cars = join(dir, "cars");
  await mkdir(cars);
  await writeFile(join(cars, liveCid + ".car"), "damaged");
  await writeFile(join(cars, "prior.car"), "older");
  await writeFile(join(cars, ".retired.json"), JSON.stringify({ prior: 0 }));
  await seed("d", "200=new");
  const next = await run();
  assert.equal(next.stage, "published", next.error);
  assert.equal(await car(), "100=one,200=new");
  assert.ok(!existsSync(join(cars, "prior.car")));
});

test("a CAR that took over another publisher's records is never rebuilt", async (t) => {
  const { atlas, cfg, dir, seed, run, inputs } = await makePublisher(t);
  const prior = "100=existing";
  const cid = "bagu" + sha256(prior).slice(0, 16);
  const publish = cfg.counties.pinal.publish!;
  publish.carBaseline = { gateway: "https://127.0.0.1:1" };
  publish.allowReplace = true;
  // Keeps the ZIPs, so only their origin can rule a rebuild out.
  Object.assign(cfg, {
    garbageCollection: {
      enabled: true,
      dryRun: true,
      diskPressure: { enabled: true, criticalWatermarkGB: 10 },
    },
  });
  atlas.pages.set("counties/AZ/pinal.json", {
    county: "pinal",
    state: "AZ",
    fips: "04021",
    groups: { county: { cid, schema: "schema", tables: "tables" } },
  });
  await seed("200", "200=new");
  const foreign = await run();
  assert.match(foreign.error!, /fetch failed/);
  assert.deepEqual(inputs, []);

  await writeFile(join(dir, "cars", cid + ".car"), prior);
  const taken = await run();
  assert.equal(taken.stage, "published", taken.error);
  atlas.setPrStatus(taken.pending!.pr, "merged");
  await rm(join(dir, "cars"), { recursive: true });
  await rm(join(dir, "out"), { recursive: true });
  inputs.length = 0;
  await seed("300", "300=later");
  const next = await run();
  assert.match(next.error!, /fetch failed/);
  assert.deepEqual(inputs, []);
});

/** A group whose last publication was made by the county's old publisher. */
async function adoptedPublication(
  t: TestContext,
  names: string[],
  write: (root: string, cid: string) => Promise<void>,
  group = "County",
) {
  const p = await makePublisher(t, false, group);
  p.cfg.counties.pinal.publish!.carBaseline = {
    gateway: "https://127.0.0.1:1",
  };
  // An older CLI or schema gave the same records another root.
  const cid = "baguoldroot";
  p.atlas.pages.set("counties/AZ/pinal.json", {
    county: "pinal",
    state: "AZ",
    fips: "04021",
    groups: {
      [group.toLowerCase()]: { cid, schema: "schema", tables: "tables" },
    },
  });
  const validated = join(p.root, "publish-runs/pinal/county/validated");
  await mkdir(validated, { recursive: true });
  for (const [i, name] of names.entries())
    await writeFile(join(validated, name), `${100 + i}=legacy`);
  await write(p.root, cid);
  return { ...p, cid };
}

test("adopted records are rebuilt even if the new root differs, for as long as the proposal is open", async (t) => {
  const names = ["run-0001.zip", "run-0002.zip"];
  const { cfg, dir, seed, run, inputs, atlas, cid, network, faults } =
    await adoptedPublication(t, names, (root, cid) =>
      writeFile(
        join(root, "publish-runs/pinal/county/state.json"),
        JSON.stringify({ cids: [cid], last: { cid }, published: names }),
      ),
    );
  const car = () => readFile(join(dir, "out", "pinal-county.car"), "utf8");
  await seed("a", "101=mined");
  network.offline = true;
  keepZips(cfg);
  const failed = await run();
  Reflect.deleteProperty(cfg, "garbageCollection");
  assert.equal(failed.stage, "failed");
  const cached = join(dir, "cars", failed.lastBuild!.cid + ".car");
  const old = join(dir, "legacy-validated", names[0]);
  await writeFile(old, "100=broken");
  assert.match((await run()).error!, /fetch failed/);
  assert.equal(await readFile(cached, "utf8"), "100=legacy,101=mined");
  await writeFile(old, "100=legacy");
  network.offline = false;
  faults.crashAt = "hash";
  assert.match((await run()).error!, /crash/);
  assert.ok(!existsSync(cached));
  delete faults.crashAt;
  const next = await run();
  assert.equal(next.stage, "published", next.error);
  assert.equal(next.last!.cid, cid);
  assert.equal(await car(), "100=legacy,101=mined");
  assert.match(atlas.proposals[0].body, /0 added, 1 updated, 1 unchanged/);

  // The live root is absent, but a retired proposal is no longer needed.
  const cars = join(dir, "cars");
  await writeFile(join(cars, "prior.car"), "older");
  // An idle pass with a dead gateway must still prune at zero retention.
  assert.equal((await run()).stage, "unchanged");
  assert.ok(!existsSync(join(cars, "prior.car")));
  assert.equal(await readFile(cached, "utf8"), "100=legacy,101=mined");
  await seed("b", "300=later");
  const again = await run();
  assert.equal(again.stage, "published", again.error);
  assert.equal(await car(), "100=legacy,101=mined,300=later");
  assert.ok(!existsSync(join(cars, "prior.car")));

  const legacy = join(dir, "legacy-validated");
  assert.deepEqual(await readdir(legacy), []);
  // Only out/ remains when the open proposal becomes the live base.
  await rm(join(cars, again.pending!.cid + ".car"));
  atlas.setPrStatus(again.pending!.pr, "merged");
  inputs.length = 0;
  assert.equal((await run()).stage, "unchanged");
  await seed("c", "400=last");
  const later = await run();
  assert.equal(later.stage, "published", later.error);
  assert.deepEqual(inputs, [["400=last"]]);
  assert.deepEqual(
    (await readdir(cars)).filter((name) => name.startsWith(".tmp-")),
    [],
  );
});

test("a CAR of the old mortgage publisher is not rebuilt, because loans may be missing here", async (t) => {
  const { run, seed, inputs } = await adoptedPublication(
    t,
    [],
    async (root, cid) => {
      const old = join(root, "publish", "pinal");
      // Adoption skipped the second loan: its last transform failed.
      await mkdir(join(old, "loans", "2026-01-02-1"), { recursive: true });
      await writeFile(
        join(old, "loans", "2026-01-02-1", "transformed.zip"),
        "1=loan",
      );
      await writeFile(
        join(old, "last.json"),
        JSON.stringify({ cid, keys: ["2026-01-02-1", "2026-01-02-2"] }),
      );
    },
    "Mortgage",
  );
  await seed("a", "3=mined");
  const next = await run();
  assert.equal(next.last!.slotCount, 1);
  assert.match(next.error!, /fetch failed/);
  assert.deepEqual(inputs, []);
});

test("a rebuild preserves the only copy of an open proposal across failures and retry", async (t) => {
  const { seed, run, dir, car, faults, liveCid, cfg, zips } =
    await publishedWithoutCar(t, { a: "100=one" });
  keepZips(cfg);
  await seed("b", "101=two");
  const first = await run();
  const cached = join(dir, "cars", first.pending!.cid + ".car");
  await rm(cached);
  await rm(join(dir, "cars", liveCid + ".car"));
  await seed("c", "102=three");
  Object.assign(cfg, noSpace);
  assert.match((await run()).error!, /Insufficient disk space/);
  assert.equal(await car(), "100=one,101=two");
  Reflect.deleteProperty(cfg, "garbageCollection");
  await rm(zips.a);
  assert.match((await run()).error!, /fetch failed/);
  assert.equal(await car(), "100=one,101=two");
  await writeFile(zips.a, "100=one");
  faults.crashAt = "hash";
  assert.match((await run()).error!, /crash/);
  assert.equal(await car(), "100=one,101=two");
  faults.crashAt = "hash+";
  assert.match((await run()).error!, /crash/);
  assert.equal(await readFile(cached, "utf8"), "100=one,101=two");
  delete faults.crashAt;
  assert.equal((await run()).stage, "published");
  assert.equal(await car(), "100=one,101=two,102=three");
  assert.equal(await readFile(cached, "utf8"), "100=one,101=two");
});

test("zero retention keeps a pending CAR, an uncertain attempt and the latest finished build", async (t) => {
  const { cfg, seed, run, dir, atlas, faults, liveCid } =
    await publishedWithoutCar(t, { a: "100=one" });
  keepZips(cfg);
  const cars = join(dir, "cars");
  await seed("b", "101=two");
  const pending = (await run()).pending!.cid;
  await rm(join(cars, liveCid + ".car"));
  atlas.atlas.propose = async () => {
    throw Error("uncertain");
  };
  await seed("c", "102=three");
  const attempt = await run();
  assert.match(attempt.error!, /uncertain/);
  await seed("d", "103=four");
  faults.crashAt = "upload";
  const finished = await run();
  assert.match(finished.error!, /crash/);
  await rm(join(cars, liveCid + ".car"));
  await writeFile(join(cars, "prior.car"), "retired");
  Object.assign(cfg, {
    garbageCollection: {
      enabled: true,
      dryRun: false,
      retention: { previousCarDays: 0 },
      diskPressure: { enabled: false },
    },
  });
  // Only the cache remains. This is not a linked failed output eligible for discard.
  await rm(join(dir, "out", "pinal-county.car"));
  await seed("e", "104=five");
  faults.crashAt = "hash";
  assert.match((await run()).error!, /crash/);
  assert.deepEqual(
    (await readdir(cars)).filter((n) => n.endsWith(".car")).sort(),
    [pending, attempt.lastBuild!.cid, finished.lastBuild!.cid]
      .map((c) => c + ".car")
      .sort(),
  );
});

test("a damaged cache does not hide the only valid published output", async (t) => {
  const { seed, run, dir, liveCid, zips } = await publishedWithoutCar(t, {
    a: "100=one",
  });
  await mkdir(join(dir, "out"));
  await writeFile(join(dir, "out", "pinal-county.car"), "100=one");
  await mkdir(join(dir, "cars"));
  await writeFile(join(dir, "cars", liveCid + ".car"), "damaged");
  await rm(zips.a);
  await seed("b", "101=two");
  const result = await run();
  assert.equal(result.stage, "published", result.error);
});

test("a failed build covers a replaced published key until the rebuild inputs are verified", async (t) => {
  const { seed, run, dir, zips, network, liveCid, cfg, inputs } =
    await publishedWithoutCar(t, { a: "100=one" });
  keepZips(cfg);
  await seed("a", "101=changed");
  network.offline = true;
  const failed = await run();
  assert.equal(failed.stage, "failed");
  const car = join(dir, "cars", failed.lastBuild!.cid + ".car");
  await rm(join(dir, "cars", liveCid + ".car"));
  Reflect.deleteProperty(cfg, "garbageCollection");
  await writeFile(zips.a, "100=bad");
  assert.match((await run()).error!, /fetch failed/);
  assert.equal(await readFile(car, "utf8"), "100=one,101=changed");
  await writeFile(zips.a, "100=one");
  Object.assign(cfg, {
    garbageCollection: {
      enabled: true,
      dryRun: false,
      retention: { previousCarDays: 0 },
      diskPressure: { enabled: true, criticalWatermarkGB: 100000 },
    },
  });
  inputs.length = 0;
  assert.match((await run()).error!, /Insufficient disk space/);
  assert.deepEqual(inputs, []);
  assert.ok(!existsSync(car));
  assert.ok(!existsSync(join(dir, "out", "pinal-county.car")));
  Reflect.deleteProperty(cfg, "garbageCollection");
  network.offline = false;
  const next = await run();
  assert.equal(next.stage, "published", next.error);
  assert.equal(
    await readFile(join(dir, "cars", next.pending!.cid + ".car"), "utf8"),
    "100=one,101=changed",
  );
});

const carNames = async (dir: string) =>
  (await readdir(join(dir, "cars")))
    .filter((name) => name.endsWith(".car"))
    .map((name) => name.slice(0, -4))
    .toSorted();

test("a checked CAR replaces its ZIPs before the upload, and a failed upload sends the same file again", async (t) => {
  const { seed, run, mined, dir, inputs, network, uploads, atlas } =
    await makePublisher(t);
  const zips = [await seed("100", "100=one"), await seed("200", "200=two")];
  network.offline = true;
  const failed = await run();
  assert.match(failed.error!, /offline/);
  const built = failed.lastBuild!.cid;
  for (const zip of zips) assert.ok(!existsSync(zip));
  assert.deepEqual(await carNames(dir), [built]);
  assert.equal((await mined())!.records, 2);

  // Records that arrive now wait for the next version.
  const later = await seed("300", "300=three");
  assert.match((await run()).error!, /offline/);
  network.offline = false;
  const sent = await run();
  assert.equal(sent.stage, "published", sent.error);
  assert.equal(sent.pending!.cid, built);
  assert.equal(sent.pending!.slotCount, 2);
  assert.equal(sent.lastUpload!.minedRecords, 2);
  assert.deepEqual(await mined(), { records: 3, published: 2, pinCursor: 3 });
  assert.deepEqual(inputs, [["100=one", "200=two"]]);
  assert.equal(uploads.length, 2);
  assert.match(atlas.proposals[0].title, /2 records/);
  assert.ok(existsSync(later));

  const next = await run();
  assert.equal(next.stage, "published", next.error);
  assert.deepEqual(inputs.slice(1), [["300=three"]]);
  assert.equal(
    await readFile(join(dir, "cars", next.pending!.cid + ".car"), "utf8"),
    "100=one,200=two,300=three",
  );
  assert.ok(!existsSync(later));
  assert.deepEqual(await mined(), { records: 3, published: 3, pinCursor: 3 });
  assert.equal((await run()).stage, "unchanged");
  assert.deepEqual(await carNames(dir), [next.pending!.cid]);
});

/** New ZIPs of up to `bytes` per build. */
const inParts = (cfg: object, bytes: number) =>
  Object.assign(cfg, { buildInputGB: bytes / 1e9 });

/** The outputs that the record list of a CAR names. */
const listedIn = (db: DatabaseSync, cid: string) =>
  db
    .prepare(
      "SELECT archive_sha256 AS sha FROM attempt_slots JOIN works USING (work_id) WHERE cid = ?",
    )
    .all(cid)
    .map(({ sha }) => sha)
    .sort();

/** Runs as the fleet does: again right after a part. */
const allParts = async (run: () => Promise<SharedPublisherStatus>) => {
  let s = await run();
  for (let part = 1; part < 20 && s.stage === "idle"; part++) s = await run();
  return s;
};

test("many new ZIPs go into the CAR in parts, and only the last CAR is uploaded", async (t) => {
  const { cfg, seed, run, mined, dir, inputs, uploads, atlas, faults, car } =
    await makePublisher(t);
  inParts(cfg, 15);
  const names = ["100=one", "200=two", "300=thr", "400=fou", "500=fiv"];
  const zips: string[] = [];
  for (const n of names) zips.push(await seed(n.slice(0, 3), n));
  // What is on the disk when a part starts.
  const seen: [number, number][] = [];
  const left = () => zips.filter((zip) => existsSync(zip)).length;
  // The ZIPs that are left when tables are written.
  const exports: number[] = [];
  faults.before = async (command) => {
    if (command === "export-tables") exports.push(left());
    if (command === "hash")
      seen.push([
        left(),
        existsSync(join(dir, "cars")) ? (await carNames(dir)).length : 0,
      ]);
  };
  const done = await allParts(run);
  assert.equal(done.stage, "published", done.error);
  assert.deepEqual(
    inputs.map((part) => part.length),
    [2, 2, 1],
  );
  // Those that came first go in first.
  assert.deepEqual(inputs.flat(), names);
  assert.deepEqual(seen, [
    [5, 0],
    [3, 1],
    [1, 1],
  ]);
  assert.equal(await car(), names.join(","));
  // Only the last CAR gets tables, once it has replaced its ZIPs.
  assert.deepEqual(exports, [0]);
  // The CAR and its tables.
  assert.equal(uploads.length, 2);
  assert.equal(atlas.proposals.length, 1);
  assert.match(atlas.proposals[0].title, /5 records/);
  assert.match(atlas.proposals[0].body, /5 added or updated/);
  assert.equal(done.pending!.slotCount, 5);
  assert.ok(zips.every((zip) => !existsSync(zip)));
  assert.deepEqual(await carNames(dir), [done.pending!.cid]);
  assert.deepEqual(await mined(), { records: 5, published: 5, pinCursor: 5 });
  assert.equal((await run()).stage, "unchanged");
});

/** Adds the downloaded record of an output, as its listing described it. */
const listedAs = (
  root: string,
  key: string,
  row: object,
  sourceId = "assessor",
) => {
  const db = openCountyDb(root, "04021");
  try {
    const made = db.select().from(publications).all();
    const { archive, lineage } = made
      .filter((p) => p.lineage.recordKey === key)
      .map((p) => ({ archive: p, lineage: p.lineage }))[0];
    db.insert(records)
      .values({
        archiveId: lineage.inputArchiveId,
        kind: "source",
        configCommit: archive.configCommit,
        sourceId,
        runId: lineage.runId,
        recordIndex: lineage.recordIndex,
        recordKey: key,
        row: JSON.stringify(row),
        location: "sources/" + key,
        sha256: archive.sha256,
        bytes: 1,
        registeredAt: 1,
      })
      .run();
  } finally {
    db.$client.close();
  }
};

for (const buildInputGB of [undefined, false] as const)
  test(`the later output of a document replaces the earlier one, with buildInputGB ${buildInputGB}`, async (t) => {
    const { cfg, root, seed, run, inputs, uploads, atlas, car } =
      await makePublisher(t);
    Object.assign(cfg, { buildInputGB });
    // The same deed, listed twice, and once more in a third way.
    for (const [key, payload, read] of [
      ["a", "100=old", 1],
      ["b", "200=one", 1],
      ["c", "100=mid", 2],
      ["d", "100=new", 3],
    ] as const) {
      await seed(key, payload);
      listedAs(root, key, { request_identifier: payload.slice(0, 3), read });
    }
    // Its listing names no document.
    await seed("e", "300=two");
    listedAs(root, "e", { read: 1 });
    const done = await allParts(run);
    assert.equal(done.stage, "published", done.error);
    assert.deepEqual(inputs, [
      ["100=old", "200=one", "300=two"],
      ["100=mid"],
      ["100=new"],
    ]);
    assert.equal(await car(), "100=new,200=one,300=two");
    // Only the last file goes out: the CAR and its tables.
    assert.equal(uploads.length, 2);
    assert.equal(atlas.proposals.length, 1);
    assert.equal((await run()).stage, "unchanged");
  });

test("outputs of different sources that share a record are still refused", async (t) => {
  const { root, seed, run, uploads } = await makePublisher(t);
  await seed("a", "100=old");
  await seed("b", "100=new");
  listedAs(root, "a", { request_identifier: "1" });
  listedAs(root, "b", { request_identifier: "1" }, "other");
  const refused = await allParts(run);
  assert.match(refused.error!, /duplicate identity/);
  assert.deepEqual(uploads, []);
});

test("a last part without space for its tables keeps its CAR, and the next run only makes them and uploads", async (t) => {
  const { cfg, seed, run, dir, inputs, uploads, faults } =
    await makePublisher(t);
  inParts(cfg, 15);
  const names = ["100=one", "200=two", "300=thr"];
  const zips: string[] = [];
  for (const n of names) zips.push(await seed(n.slice(0, 3), n));
  faults.fullAt = "export-tables";
  const refused = await allParts(run);
  assert.equal(refused.error, NO_ROOM);
  assert.deepEqual(
    inputs.map((part) => part.length),
    [2, 1],
  );
  const { cid } = refused.lastBuild!;
  assert.ok(zips.every((zip) => !existsSync(zip)));
  assert.deepEqual(await carNames(dir), [cid]);
  assert.equal(await readCar(dir, cid), names.join());
  assert.deepEqual(uploads, []);

  delete faults.fullAt;
  const commands: string[] = [];
  faults.before = async (command) => void commands.push(command);
  const sent = await run();
  assert.equal(sent.stage, "published", sent.error);
  assert.equal(sent.pending!.cid, cid);
  // Before the tables it checks the file that it is about to send.
  assert.deepEqual(commands, ["validate", "export-tables", "upload", "upload"]);
});

test("a last part without its tables stops no later build if older CARs are kept", async (t) => {
  const { cfg, seed, run, dir, atlas, inputs, faults } = await makePublisher(t);
  await seed("100", "100=one");
  const open = (await run()).pending!;
  Object.assign(cfg, {
    garbageCollection: {
      enabled: true,
      dryRun: false,
      retention: { previousCarDays: 3 },
      diskPressure: { enabled: true, criticalWatermarkGB: 10 },
    },
  });
  inParts(cfg, 15);
  const names = ["200=two", "300=thr", "400=fou"];
  for (const n of names) await seed(n.slice(0, 3), n);
  faults.crashAt = "export-tables";
  const failed = await allParts(run);
  assert.match(failed.error!, /crash/);
  assert.deepEqual(
    inputs.slice(1).map((part) => part.length),
    [2, 1],
  );
  // A dry run is not done either before it has made the tables.
  assert.match((await run({ dryRun: true })).error!, /crash/);
  delete faults.crashAt;
  // The part before is kept too, but was never uploaded.
  assert.equal(
    await readCar(dir, failed.lastBuild!.cid),
    ["100=one", ...names].join(),
  );
  atlas.setPrStatus(open.pr, "merged");
  await seed("500", "500=fiv");
  const done = await allParts(run);
  assert.equal(done.stage, "published", done.error);
  assert.equal(
    await readCar(dir, done.pending!.cid),
    ["100=one", ...names, "500=fiv"].join(),
  );
});

test("a build that stops between two parts goes on with the rest", async (t) => {
  const { cfg, seed, run, mined, dir, inputs, atlas, faults } =
    await makePublisher(t);
  await seed("100", "100=old");
  atlas.setPrStatus((await run()).pending!.pr, "merged");
  inParts(cfg, 15);
  const names = ["100=one", "200=two", "300=thr", "400=fou"];
  const zips = new Map<string, string>();
  for (const n of names) zips.set(n, await seed(n.slice(0, 3), n));
  const left = () => names.filter((n) => existsSync(zips.get(n)!));
  inputs.length = 0;
  faults.before = async (command) => {
    if (command === "hash" && inputs.length) throw Error("crash");
  };
  assert.match((await allParts(run)).error!, /crash/);
  const first = inputs[0];
  assert.equal(first.length, 2);
  assert.deepEqual(
    left(),
    names.filter((n) => !first.includes(n)),
  );
  assert.equal(atlas.proposals.length, 1);
  assert.equal((await mined())!.records, 4);
  faults.before = undefined;
  const done = await allParts(run);
  assert.equal(done.stage, "published", done.error);
  assert.deepEqual(inputs.flat().sort(), names);
  assert.deepEqual(left(), []);
  assert.equal(await readCar(dir, done.pending!.cid), names.join(","));
  atlas.setPrStatus(done.pending!.pr, "merged");
  assert.equal((await run()).last!.slotCount, 4);
});

for (const first of [true, false])
  test(`${first ? "the first" : "a"} part goes out only with what it has if a new version makes no more records`, async (t) => {
    const { cfg, seed, run, repin, report, dir, atlas, inputs, faults } =
      await makePublisher(t);
    // Until ZIPs may go, no CAR replaces them.
    if (first) keepZips(cfg);
    const old = await Promise.all(
      ["100", "200", "300"].map((key) => seed(key, key + "=old")),
    );
    atlas.setPrStatus((await run()).pending!.pr, "merged");
    await run();
    assert.ok(old.every((zip) => existsSync(zip) === first));
    Reflect.deleteProperty(cfg, "garbageCollection");
    inParts(cfg, 15);
    const names = ["100=new", "200=new", "300=new", "400=new"];
    const zips = await Promise.all(names.map((n) => seed(n.slice(0, 3), n)));
    inputs.length = 0;
    faults.before = async (command) => {
      if (command === "hash" && inputs.length) throw Error("crash");
    };
    assert.match((await allParts(run)).error!, /crash/);
    faults.before = undefined;
    report.transforms = { rewritten: { dataset: "parcels" } };
    report.publications = { County: ["rewritten"] };
    await repin(COMMIT_B, ["parcel_identifier"]);
    const sent = await run();
    const inCar = (await readCar(dir, sent.pending!.cid)).split(",");
    assert.equal(inCar.filter((s) => s.endsWith("=new")).length, 2);
    assert.equal(sent.pending!.slotCount, inCar.length);
    // What did not get into the CAR is still there.
    assert.equal(zips.filter((zip) => existsSync(zip)).length, 2);
  });

test("the record list of a part names what is in it, also after a crash and with later versions", async (t) => {
  const { cfg, seed, run, repin, report, dir, atlas, inputs, faults } =
    await makePublisher(t);
  await seed("100", "100=one");
  atlas.setPrStatus((await run()).pending!.pr, "merged");
  await run();
  inParts(cfg, 1);
  const db = new DatabaseSync(join(dir, "catalog.sqlite"));
  t.after(() => db.close());
  await seed("100", "100=two");
  await seed("200", "200=x");
  db.exec(`CREATE TRIGGER crash BEFORE INSERT ON attempts
           BEGIN SELECT RAISE(ABORT, 'crash'); END`);
  assert.match((await run()).error!, /crash/);
  db.exec("DROP TRIGGER crash");
  // The next part leaves the newest version out.
  await seed("100", "100=three");
  inputs.length = 0;
  faults.before = async (command) => {
    if (command === "hash" && inputs.length) throw Error("crash");
  };
  assert.match((await allParts(run)).error!, /crash/);
  faults.before = undefined;
  report.transforms = { rewritten: { dataset: "parcels" } };
  report.publications = { County: ["rewritten"] };
  await repin(COMMIT_B, ["parcel_identifier"]);
  const { cid, slotCount } = (await run()).pending!;
  const records = ["100=two", "200=x"];
  assert.equal(await readCar(dir, cid), records.join());
  assert.equal(slotCount, 2);
  assert.deepEqual(listedIn(db, cid), records.map(sha256).sort());
});

test("the record list keeps the version that a CAR has if a new configuration no longer makes it", async (t) => {
  const { seed, run, repin, report, dir, atlas, network } =
    await makePublisher(t);
  await seed("100", "100=old");
  atlas.setPrStatus((await run()).pending!.pr, "merged");
  await run();
  await seed("100", "100=new");
  network.offline = true;
  assert.match((await run()).error!, /offline/);
  network.offline = false;
  const db = new DatabaseSync(join(dir, "catalog.sqlite"));
  t.after(() => db.close());
  // It never went out, so its records go out with the next one.
  db.exec("UPDATE newest_car SET upload_started = 0");
  report.transforms = { rewritten: { dataset: "parcels" } };
  report.publications = { County: ["rewritten"] };
  await repin(COMMIT_B, ["parcel_identifier"]);
  await seed("300", "300=third", undefined, "rewritten");
  const { cid } = (await run()).pending!;
  const records = ["100=new", "300=third"];
  assert.equal(await readCar(dir, cid), records.join());
  assert.deepEqual(listedIn(db, cid), records.map(sha256).sort());
});

test("adopted records go into the first part together", async (t) => {
  const { root, cfg, seed, run, inputs } = await makePublisher(t);
  const legacy = join(root, "publish-runs", "pinal", "county", "validated");
  await mkdir(legacy, { recursive: true });
  const adopted = ["100=one", "200=two", "300=three"];
  for (const [i, record] of adopted.entries())
    await writeFile(join(legacy, `run-000${i}.zip`), record);
  await seed("400", "400=four");
  await seed("500", "500=five");
  inParts(cfg, 1);
  const done = await allParts(run);
  assert.equal(done.stage, "published", done.error);
  assert.deepEqual(inputs, [adopted, ["400=four"], ["500=five"]]);
});

test("many parts after a CAR that never went out do not block the group", async (t) => {
  const { cfg, seed, run, hooks, inputs, uploads } = await makePublisher(t);
  Object.assign(cfg, {
    garbageCollection: {
      enabled: true,
      dryRun: false,
      retention: { previousCarDays: 3 },
      diskPressure: { enabled: true, criticalWatermarkGB: 10 },
    },
  });
  await seed("100", "100=one");
  hooks.beforeRun = (_service, _key, name) => {
    if (name === "upload-artifacts") throw Error("stopped");
  };
  await run().catch(() => {});
  delete hooks.beforeRun;
  assert.equal(uploads.length, 0);
  inParts(cfg, 1);
  for (let i = 0; i < 7; i++) await seed(`${200 + i}`, `${200 + i}=x`);
  const done = await allParts(run);
  assert.equal(done.stage, "published", done.error);
  assert.equal(inputs.length, 8);
  assert.equal(done.pending!.slotCount, 8);
});

test("a CAR that waited for its upload takes all new records at once", async (t) => {
  const { cfg, seed, run, hooks, inputs, uploads } = await makePublisher(t);
  inParts(cfg, 1);
  await seed("100", "100=one");
  hooks.beforeRun = async (_service, _key, name) => {
    if (name !== "upload-artifacts") return;
    await seed("200", "200=two");
    await seed("300", "300=three");
  };
  slowUploads(t);
  const s = await run();
  assert.equal(s.stage, "published", s.error);
  assert.deepEqual(inputs, [["100=one"], ["200=two", "300=three"]]);
  assert.equal(uploads.length, 2);
});

test("many parts do not push out the record list of a closed proposal that Atlas takes after all", async (t) => {
  const { cfg, seed, run, atlas, inputs, dir, faults } = await makePublisher(t);
  await seed("100", "100=one");
  atlas.setPrStatus((await run()).pending!.pr, "closed");
  inParts(cfg, 1);
  const names = Array.from({ length: 8 }, (_, i) => `${200 + i}=x`);
  for (const n of names) await seed(n.slice(0, 3), n);
  inputs.length = 0;
  faults.before = async (command) => {
    if (command !== "hash" || inputs.length !== 6) return;
    const { path, content } = atlas.proposals[0];
    atlas.pages.set(path, JSON.parse(content));
  };
  const done = await allParts(run);
  assert.equal(done.stage, "published", done.error);
  assert.equal(inputs.length, 8);
  assert.equal(done.last!.slotCount, 1);
  assert.equal(done.pending!.slotCount, 9);
  assert.equal(
    await readCar(dir, done.pending!.cid),
    ["100=one", ...names].join(","),
  );
});

test("a clock that goes back does not cost the newest CAR its record list", async (t) => {
  const { cfg, seed, run, dir } = await makePublisher(t);
  inParts(cfg, 1);
  const records = [1, 2, 3, 4, 5, 6, 7].map((i) => `${i}00=x`);
  for (const r of records) await seed(r.slice(0, 3), r);
  await run();
  const db = new DatabaseSync(join(dir, "catalog.sqlite"));
  t.after(() => db.close());
  // Every CAR before was made at a later time than the next one.
  db.exec(`CREATE TRIGGER later AFTER INSERT ON attempts
           BEGIN UPDATE attempts SET created_at = created_at + 1000 WHERE cid <> NEW.cid; END`);
  const s = await allParts(run);
  assert.equal(s.stage, "published", s.error);
  assert.deepEqual(listedIn(db, s.pending!.cid), records.map(sha256).sort());
});

test("in parts, the output that came last wins a record that two of them have", async (t) => {
  const { cfg, seed, run, dir } = await makePublisher(t);
  inParts(cfg, 1);
  const keys = ["100", "200", "300", "400"];
  for (const key of keys) await seed("old-" + key, key + "=old");
  for (const key of keys) await seed(key, key + "=new");
  const done = await allParts(run);
  assert.equal(done.stage, "published", done.error);
  assert.equal(
    await readCar(dir, done.pending!.cid),
    keys.map((key) => key + "=new").join(),
  );
});

test("a dry run set while the catalog notes the upload stops the upload", async (t) => {
  const { seed, run, uploads, cfg } = await makePublisher(t);
  await seed("100", "100=one");
  const { postMessage } = Worker.prototype;
  t.mock.method(
    Worker.prototype,
    "postMessage",
    function (this: Worker, message: { method?: string } | null) {
      if (message?.method === "startUpload")
        cfg.counties.pinal.publish!.dryRun = true;
      return Reflect.apply(postMessage, this, [message]);
    },
  );
  await run();
  assert.equal(cfg.counties.pinal.publish!.dryRun, true);
  assert.deepEqual(uploads, []);
});

test("the status counts the catalog outside the main thread", async (t) => {
  const { seed, run, mined } = await makePublisher(t);
  await seed("100", "100=one");
  await run();
  t.mock.method(SharedPublisherCatalog.prototype, "minedCounts", () => {
    throw Error("counted on the main thread");
  });
  assert.deepEqual(await mined(), { records: 1, published: 1, pinCursor: 1 });
});

test("a stuck count does not hold up the next one", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const [stuck, next] = [1, 2].map(() => countMined("missing", {}));
  const failed = assert.rejects(stuck, /took too long/);
  await Promise.resolve();
  t.mock.timers.tick(120_000);
  await failed;
  assert.equal(await next, undefined);
});

test("a closed proposal loses nothing: its records go out with the next version", async (t) => {
  const { seed, run, mined, dir, atlas, inputs } = await makePublisher(t);
  await seed("100", "100=one");
  const first = await run();
  assert.equal(first.stage, "published", first.error);
  atlas.setPrStatus(first.pending!.pr, "closed");
  await seed("200", "200=two");
  const next = await run();
  assert.equal(next.stage, "published", next.error);
  assert.deepEqual(inputs, [["100=one"], ["200=two"]]);
  assert.equal(next.pending!.slotCount, 2);
  assert.equal((await mined())!.published, 2);

  // Without new records the same file is proposed again.
  atlas.setPrStatus(next.pending!.pr, "closed");
  const again = await run();
  assert.equal(again.stage, "published", again.error);
  assert.equal(again.pending!.cid, next.pending!.cid);
  assert.equal(again.pending!.slotCount, 2);
  assert.equal(inputs.length, 2);
  assert.deepEqual(await carNames(dir), [next.pending!.cid]);
  atlas.setPrStatus(again.pending!.pr, "merged");
  const merged = await run();
  assert.equal(merged.stage, "unchanged", merged.error);
  assert.equal(merged.last!.cid, next.pending!.cid);
  assert.equal((await mined())!.published, 2);
});

test("at most the published, the proposed and the newest CAR stay", async (t) => {
  const { seed, run, dir, atlas, network } = await makePublisher(t);
  await seed("100", "100=one");
  const live = (await run()).pending!;
  atlas.setPrStatus(live.pr, "merged");
  await seed("200", "200=two");
  const proposed = (await run()).pending!;
  assert.deepEqual(await carNames(dir), [live.cid, proposed.cid].toSorted());
  await seed("300", "300=three");
  network.offline = true;
  const waiting = (await run()).lastBuild!;
  const three = [live.cid, proposed.cid, waiting.cid].toSorted();
  assert.deepEqual(await carNames(dir), three);
  await seed("400", "400=four");
  await run();
  assert.deepEqual(await carNames(dir), three);
  network.offline = false;
  // The open proposal is merged while a newer CAR waits.
  atlas.setPrStatus(proposed.pr, "merged");
  const sent = await run();
  assert.equal(sent.stage, "published", sent.error);
  assert.equal(sent.pending!.cid, waiting.cid);
  assert.equal(sent.last!.cid, proposed.cid);
  assert.deepEqual(await carNames(dir), [proposed.cid, waiting.cid].toSorted());
});

test("the published CAR goes before the upload once IPFS has it", async (t) => {
  const { seed, run, compact, dir, atlas, network, hooks, inputs } =
    await makePublisher(t);
  await seed("100", "100=one");
  const live = (await run()).pending!;
  atlas.setPrStatus(live.pr, "merged");
  await seed("200", "200=two");
  network.offline = true;
  const waiting = (await run()).lastBuild!;
  // Without a proof it stays, and the next clean-up asks again.
  assert.deepEqual(await carNames(dir), [live.cid, waiting.cid].toSorted());
  const asked: string[][] = [];
  let served = false;
  hooks.onIpfs = (cids) => {
    asked.push([...cids]);
    return served;
  };
  await compact();
  assert.deepEqual(await carNames(dir), [live.cid, waiting.cid].toSorted());
  served = true;
  await compact();
  assert.deepEqual(asked, [[live.cid], [live.cid]]);
  assert.deepEqual(await carNames(dir), [waiting.cid]);
  // Without the file there is nothing to ask for.
  await compact();
  assert.equal(asked.length, 2);

  // A failed upload and new records need only the newest CAR.
  assert.match((await run()).error!, /offline/);
  await seed("300", "300=three");
  network.offline = false;
  const sent = await run();
  assert.equal(sent.stage, "published", sent.error);
  atlas.setPrStatus(sent.pending!.pr, "closed");
  await seed("400", "400=four");
  const next = await run();
  assert.equal(next.stage, "published", next.error);
  assert.equal(
    await readCar(dir, next.pending!.cid),
    "100=one,200=two,300=three,400=four",
  );
  assert.equal(inputs.flat().length, 4);
  atlas.setPrStatus(next.pending!.pr, "merged");
  const merged = await run();
  assert.equal(merged.stage, "unchanged", merged.error);
  assert.equal(merged.last!.cid, next.pending!.cid);
});

test("the build itself deletes the published CAR, but never an open proposal", async (t) => {
  const { seed, run, dir, atlas, network, hooks } = await makePublisher(t);
  hooks.onIpfs = () => true;
  await seed("100", "100=one");
  const live = (await run()).pending!;
  assert.deepEqual(await carNames(dir), [live.cid]);
  atlas.setPrStatus(live.pr, "merged");
  await seed("200", "200=two");
  const proposed = (await run()).pending!;
  assert.deepEqual(await carNames(dir), [proposed.cid]);
  await seed("300", "300=three");
  network.offline = true;
  const waiting = (await run()).lastBuild!;
  assert.deepEqual(await carNames(dir), [proposed.cid, waiting.cid].toSorted());
});

test("the published CAR stays for as long as previousCarDays says", async (t) => {
  const { cfg, seed, run, dir, atlas, hooks } = await makePublisher(t);
  Object.assign(cfg, {
    garbageCollection: {
      enabled: true,
      dryRun: false,
      retention: { previousCarDays: 7 },
      diskPressure: { enabled: false },
    },
  });
  hooks.onIpfs = () => true;
  await seed("100", "100=one");
  const live = (await run()).pending!;
  atlas.setPrStatus(live.pr, "merged");
  await seed("200", "200=two");
  const { cid } = (await run()).pending!;
  assert.deepEqual(await carNames(dir), [live.cid, cid].toSorted());
});

const readCar = (dir: string, cid: string) =>
  readFile(join(dir, "cars", cid + ".car"), "utf8");

/** Every look at the clock takes an hour, so each upload waited too long. */
const slowUploads = (t: TestContext) => {
  let now = Date.now();
  return t.mock.method(Date, "now", () => (now += 3600_000));
};

test("a CAR that waited long for its upload takes the new records just before it, once", async (t) => {
  const { seed, run, mined, hooks, dir, inputs, uploads, atlas } =
    await makePublisher(t);
  await seed("100", "100=one");
  let late = "";
  hooks.beforeRun = async (_service, _key, name) => {
    if (name === "upload-artifacts") late ||= await seed("200", "200=two");
  };
  slowUploads(t);
  const s = await run();
  assert.equal(s.stage, "published", s.error);
  assert.equal(await readCar(dir, s.pending!.cid), "100=one,200=two");
  assert.deepEqual(inputs, [["100=one"], ["200=two"]]);
  assert.equal(uploads.length, 2);
  assert.ok(!existsSync(late));
  assert.deepEqual(await carNames(dir), [s.pending!.cid]);
  assert.match(atlas.proposals[0].title, /2 records/);
  assert.equal(s.lastBuild!.cid, s.pending!.cid);
  assert.equal(s.lastBuild!.pinCursor, 2);
  assert.deepEqual([s.lastUpload!.minedRecords, s.pending!.slotCount], [2, 2]);
  assert.deepEqual(await mined(), { records: 2, published: 2, pinCursor: 2 });
  assert.equal((await run()).stage, "unchanged");
});

/** A group on Atlas with 100, and an open proposal that adds 200. */
async function openProposal(p: Awaited<ReturnType<typeof makePublisher>>) {
  await p.seed("100", "100=one");
  p.atlas.setPrStatus((await p.run()).pending!.pr, "merged");
  await p.seed("200", "200=two");
  const s = await p.run();
  assert.notEqual(s.last!.cid, s.pending!.cid);
  return s.pending!;
}

for (const step of ["build-snapshot", "upload-artifacts"])
  test(`a proposal that merges just before ${step} becomes the base of the next one`, async (t) => {
    const p = await makePublisher(t);
    const open = await openProposal(p);
    await p.seed("300", "300=three");
    let merged = false;
    p.hooks.beforeRun = async (_service, _key, name) => {
      if (name !== step || merged) return;
      merged = true;
      p.atlas.setPrStatus(open.pr, "merged");
      await p.seed("400", "400=four");
    };
    slowUploads(t);
    const s = await p.run();
    assert.equal(s.stage, "published", s.error);
    assert.deepEqual([s.last!.cid, s.last!.pr], [open.cid, open.pr]);
    assert.notEqual(s.pending!.pr, open.pr);
    assert.equal(
      await readCar(p.dir, s.pending!.cid),
      "100=one,200=two,300=three,400=four",
    );
  });

test("a merge that only the catalog has noted does not stop the restarted upload", async (t) => {
  const p = await makePublisher(t);
  const open = await openProposal(p);
  await p.seed("300", "300=three");
  const resume = await crashedPass(p, "beforeRun", "upload-artifacts");
  p.atlas.setPrStatus(open.pr, "merged");
  await p.seed("400", "400=four");
  slowUploads(t);
  p.hooks.afterRun = (_service, _key, name) => {
    if (name === "upload-artifacts") throw Error("stopped");
  };
  await assert.rejects(resume(), /stopped/);
  delete p.hooks.afterRun;
  p.network.offline = true;
  const failed = await resume();
  assert.match(failed.error!, /offline/);
  assert.deepEqual([failed.last!.cid, failed.pending], [open.cid, undefined]);
  p.network.offline = false;
  const s = await p.run();
  assert.equal(s.stage, "published", s.error);
  assert.equal(s.last!.cid, open.cid);
  assert.equal(
    await readCar(p.dir, s.pending!.cid),
    "100=one,200=two,300=three,400=four",
  );
});

test("an outdated copy of the Atlas page does not block the group", async (t) => {
  const p = await makePublisher(t);
  const open = await openProposal(p);
  const old = structuredClone([...p.atlas.pages][0][1]);
  p.atlas.setPrStatus(open.pr, "merged");
  await p.seed("300", "300=three");
  const { page } = p.atlas.atlas;
  p.atlas.atlas.page = async (repo, path, fresh) =>
    fresh ? page(repo, path) : structuredClone(old);
  const s = await p.run();
  assert.equal(s.stage, "published", s.error);
  assert.equal(s.last!.cid, open.cid);
});

for (const full of [false, true])
  test(`another publisher's CID is not replaced ${full ? "by a full build" : "by a CAR"}, also if only GitHub itself lists it yet`, async (t) => {
    const p = await makePublisher(t);
    if (full) await p.repin(COMMIT_B);
    const open = await openProposal(p);
    const [path, old] = structuredClone([...p.atlas.pages][0]);
    p.atlas.setPrStatus(open.pr, "merged");
    p.atlas.pages.get(path)!.groups.county.cid = "other";
    await p.seed("300", "300=three");
    const { page } = p.atlas.atlas;
    p.atlas.atlas.page = async (repo, at, fresh) =>
      fresh ? page(repo, at) : structuredClone(old);
    const s = await p.run();
    assert.equal(s.stage, "blocked");
    assert.match(s.error!, /baseline changed/);
    assert.equal(p.atlas.proposals.length, 2);
  });

test("a foreign group that only GitHub itself lists yet stops the first CAR", async (t) => {
  const p = await makePublisher(t);
  const foreign = {
    county: "pinal",
    state: "AZ",
    fips: "04021",
    groups: { county: { cid: "other", schema: "schema", tables: "tables" } },
  };
  p.atlas.atlas.page = async (_repo, _path, fresh) =>
    fresh ? structuredClone(foreign) : null;
  const zip = await p.seed("100", "100=one");
  assert.match((await p.run()).error!, /set publish.allowReplace/);
  assert.ok(existsSync(zip));
  assert.deepEqual(p.inputs, []);
});

test("a CAR whose upload failed goes out unchanged, however long it waits", async (t) => {
  const { seed, run, network, inputs } = await makePublisher(t);
  await seed("100", "100=one");
  network.offline = true;
  const failed = await run();
  assert.match(failed.error!, /offline/);
  await seed("200", "200=two");
  network.offline = false;
  slowUploads(t);
  const sent = await run();
  assert.equal(sent.stage, "published", sent.error);
  assert.equal(sent.pending!.cid, failed.lastBuild!.cid);
  assert.deepEqual(inputs, [["100=one"]]);
});

/** Runs a publish pass whose process ends at a step, up to that step. */
async function crashedPass(
  p: Awaited<ReturnType<typeof makePublisher>>,
  at: "beforeRun" | "afterRun",
  step: string,
) {
  const id = "SharedPublisher::04021~county";
  const saved = structuredClone(p.h.stores.get(id));
  p.hooks.journal = new Map();
  p.hooks[at] = (service, _key, name) => {
    if (service === "SharedPublisher" && name === step) throw Error("stopped");
  };
  await assert.rejects(p.run(), /stopped/);
  delete p.hooks[at];
  /** The same pass in the next process: finished steps are not repeated. */
  return async () => {
    if (saved) p.h.stores.set(id, structuredClone(saved));
    else p.h.stores.delete(id);
    const result = await p.run();
    delete p.hooks.journal;
    return result;
  };
}

for (const at of ["beforeRun", "afterRun"] as const)
  test(`a restart ${at === "beforeRun" ? "before" : "right after"} the upload continues with the newest CAR`, async (t) => {
    const p = await makePublisher(t);
    await p.seed("100", "100=one");
    if (at === "afterRun") slowUploads(t);
    const resume = await crashedPass(p, at, "upload-artifacts");
    const [built] = await carNames(p.dir);
    // out/ can be from any other build by then.
    await rm(join(p.dir, "out"), { recursive: true });
    await mkdir(join(p.dir, "out"));
    await writeFile(join(p.dir, "out", "pinal-county.car"), "999=other");
    const s = await resume();
    assert.equal(s.stage, "published", s.error);
    assert.equal(s.pending!.cid, built);
    assert.equal(await p.car(), "100=one");
    assert.deepEqual(p.inputs, [["100=one"]]);
  });

test("an update cuts an upload in its first half hour only, and no build", async (t) => {
  const p = await makePublisher(t);
  const stops = await stageUpdate(t, p);
  const { now } = Date;
  let later = 0;
  t.mock.method(Date, "now", () => now() + later);
  p.h.stores
    .get("HarvestFleet::studio")!
    .set("busy:cli:publish:04021~county", Date.parse("2026-12-20"));
  const seen: [string, boolean][] = [];
  p.faults.before = async (command) => {
    if (!["hash", "upload"].includes(command)) return;
    seen.push([command, await stops()]);
    if (seen.length !== 2) return;
    later = 30 * 60_000 - 1000;
    assert.equal(await stops(), true);
    later += 1000;
    assert.equal(await stops(), false);
    later = 0;
  };
  await p.seed("100", "100=one");
  const s = await p.run();
  assert.equal(s.stage, "published", s.error);
  // The tables follow the CAR, which would have to go again.
  assert.deepEqual(seen, [
    ["hash", false],
    ["upload", true],
    ["upload", false],
  ]);
});

for (const sent of ["in part", "whole"])
  test(`an update does not cut the upload of a CAR that was sent before ${sent}`, async (t) => {
    const p = await makePublisher(t);
    await p.seed("100", "100=one");
    let again: () => Promise<SharedPublisherStatus> = p.run;
    if (sent === "whole") {
      again = await crashedPass(p, "afterRun", "upload-artifacts");
      // As after a later build that gave the same CAR.
      const db = new DatabaseSync(join(p.dir, "catalog.sqlite"));
      db.exec("UPDATE newest_car SET upload_started = 0");
      db.close();
    } else {
      p.faults.before = async (command) => {
        if (command === "upload") throw Error("cut");
      };
      assert.match((await p.run()).error!, /cut/);
    }
    const [built] = await carNames(p.dir);
    const stops = await stageUpdate(t, p);
    const seen: boolean[] = [];
    p.faults.before = async (command) => {
      if (command === "upload") seen.push(await stops());
    };
    const s = await again();
    assert.equal(s.stage, "published", s.error);
    assert.equal(s.pending!.cid, built);
    assert.deepEqual(p.inputs, [["100=one"]]);
    assert.deepEqual(seen, [false, false]);
  });

test("an update does not wait for an upload that has not begun", async (t) => {
  const p = await makePublisher(t, false, "County", ["County", "Tax"]);
  await p.seed("100", "100=one");
  await seedValidatedOutput({
    root: p.root,
    recordKey: "100",
    payload: "100=tax",
    runId: "tax",
    transformId: "taxes",
    datasetId: "parcels",
    publicationGroup: "Tax",
    configCommit: COMMIT_A,
    generation: p.cfg.counties.pinal.generation,
  });
  const stops = await stageUpdate(t, p);
  const queued = Promise.withResolvers<void>();
  const seen: boolean[] = [];
  let tax: Promise<SharedPublisherStatus> | undefined;
  p.hooks.beforeRun = (_service, key, name) => {
    if (key === "04021~tax" && name === "upload-artifacts") queued.resolve();
  };
  p.faults.before = async (command) => {
    if (command !== "upload" || tax) return;
    tax = p.h.invoke("SharedPublisher", "04021~tax", "run", {});
    await queued.promise;
    await setTimeout(50);
    seen.push(await stops());
  };
  assert.equal((await p.run()).stage, "published");
  assert.equal((await tax!).stage, "published");
  assert.deepEqual(seen, [true]);
});

test("a restarted upload does not wait for a place among the builds", async (t) => {
  const p = await makePublisher(t);
  await p.seed("100", "100=one");
  const resume = await crashedPass(p, "beforeRun", "upload-artifacts");
  // Other groups' builds have every place.
  p.cfg.publishConcurrency = 0;
  const s = await resume();
  assert.equal(s.stage, "published", s.error);
  assert.deepEqual(p.inputs, [["100=one"]]);
});

test("a restarted upload that has to build after all waits for a place", async (t) => {
  const p = await makePublisher(t);
  await p.seed("100", "100=one");
  // Atlas takes the proposal, but its reply is lost.
  const { propose } = p.atlas.atlas;
  let pr = "";
  p.atlas.atlas.propose = async (proposal) => {
    pr = await propose!(proposal);
    throw Error("lost reply");
  };
  assert.match((await p.run()).error!, /lost reply/);
  p.atlas.atlas.propose = propose;
  await p.seed("200", "200=two");
  const resume = await crashedPass(p, "beforeRun", "upload-artifacts");
  p.atlas.setPrStatus(pr, "merged");
  p.cfg.publishConcurrency = 0;
  const resumed = resume();
  await setTimeout(300);
  assert.deepEqual(p.inputs, [["100=one"]]);
  p.cfg.publishConcurrency = 1;
  await reconcile(p.h);
  const s = await resumed;
  assert.equal(s.stage, "published", s.error);
  assert.deepEqual(p.inputs, [["100=one"], ["200=two"]]);
  assert.equal(await readCar(p.dir, s.pending!.cid), "100=one,200=two");
});

test("a restart after a waiting CAR was updated sends the updated one", async (t) => {
  const p = await makePublisher(t);
  await p.seed("100", "100=one");
  const resume = await crashedPass(p, "beforeRun", "upload-artifacts");
  await p.seed("200", "200=two");
  // The upload step ends after its update, before Restate knows of it.
  slowUploads(t);
  p.hooks.afterRun = (_service, _key, name) => {
    if (name === "upload-artifacts") throw Error("stopped");
  };
  await assert.rejects(resume(), /stopped/);
  delete p.hooks.afterRun;
  const s = await resume();
  assert.equal(s.stage, "published", s.error);
  assert.equal(await readCar(p.dir, s.pending!.cid), "100=one,200=two");
  assert.deepEqual(p.inputs, [["100=one"], ["200=two"]]);
  assert.equal(s.pending!.slotCount, 2);
  assert.deepEqual(await carNames(p.dir), [s.pending!.cid]);
});

test("a turn that goes on after a restart stops when other outputs took the places of lost ones", async (t) => {
  const p = await makePublisher(t);
  await p.seed("100", "100=one");
  await p.seed("200", "200=two");
  const resume = await crashedPass(p, "afterRun", "ingest-page:0");
  const db = openCountyDb(p.root, "04021");
  db.$client.exec("DELETE FROM publications WHERE position = 1");
  db.$client.close();
  await p.seed("300", "300=three");
  const s = await resume();
  assert.equal(s.stage, "blocked");
  assert.match(s.error!, /lost outputs of County/);
});

test("a turn that took one page per step ends after the same steps when it is replayed", async (t) => {
  const p = await makePublisher(t);
  const entry = "SharedPublisher::04021~county::";
  const pages = [0, 1000, 2000, 3000].map(
    (at) =>
      [
        `${entry}ingest-page:${at}`,
        { ok: true, nextCursor: at + 1000, ingestedWorks: 0, activeSlots: 0 },
      ] as const,
  );
  p.hooks.journal = new Map<string, unknown>([
    [entry + "count-outputs", { ok: true, total: 5000 }],
    ...pages,
  ]);
  const s = await p.run();
  assert.deepEqual([s.stage, s.pinCursor], ["ingesting", 4000], s.error);
});

test("a pass that v0.1.281 started finishes as it would have there", async (t) => {
  const p = await makePublisher(t);
  keepZips(p.cfg);
  const zip = await p.seed("100", "100=one");
  const resume = await crashedPass(p, "beforeRun", "upload-artifacts");
  const entry = "SharedPublisher::04021~county::build-snapshot";
  const build = p.hooks.journal!.get(entry) as Record<string, unknown>;
  assert.equal(build.newest, false);
  delete build.newest;
  delete build.pinCursor;
  Reflect.deleteProperty(p.cfg, "garbageCollection");
  const s = await resume();
  assert.equal(s.stage, "published", s.error);
  assert.ok(existsSync(zip));
  assert.deepEqual(await p.mined(), { records: 1, published: 1, pinCursor: 1 });
  assert.equal(s.lastBuild!.pinCursor, 1);

  // Its open proposal can have a record that the next build lacks, so the
  // ZIPs stay until it is settled.
  const second = await p.seed("200", "200=two");
  const next = await p.run();
  assert.equal(next.stage, "published", next.error);
  assert.ok(existsSync(zip) && existsSync(second));
  p.atlas.setPrStatus(next.pending!.pr, "merged");
  const third = await p.seed("300", "300=three");
  const adopted = await p.run();
  assert.equal(adopted.stage, "published", adopted.error);
  for (const path of [zip, second, third]) assert.ok(!existsSync(path));
  assert.equal(
    await readCar(p.dir, adopted.pending!.cid),
    "100=one,200=two,300=three",
  );
});

test("a newest CAR that was never uploaded and is gone stops the group until it is restored", async (t) => {
  const { seed, run, dir, network, atlas } = await makePublisher(t);
  await seed("100", "100=one");
  network.offline = true;
  const { cid } = (await run()).lastBuild!;
  const cached = join(dir, "cars", cid + ".car");
  // Its other link is enough.
  await rm(cached);
  assert.match((await run()).error!, /offline/);
  assert.equal(await readFile(cached, "utf8"), "100=one");

  await rm(cached);
  await writeFile(join(dir, "out", "pinal-county.car"), "100=broken");
  const zip = await seed("200", "200=two");
  network.offline = false;
  const blocked = await run();
  assert.equal(blocked.stage, "blocked");
  assert.match(blocked.error!, /never uploaded. Restore it from a backup/);
  assert.ok(existsSync(zip));
  assert.equal(atlas.proposals.length, 0);

  await writeFile(cached, "100=one");
  const restored = await run();
  assert.equal(restored.stage, "published", restored.error);
  assert.equal(restored.pending!.cid, cid);
});

test("a damaged newest CAR that was uploaded comes back from the gateway", async (t) => {
  const { seed, run, dir, inputs } = await makePublisher(t);
  await seed("100", "100=one");
  const { cid } = (await run()).pending!;
  await rm(join(dir, "out"), { recursive: true });
  await writeFile(join(dir, "cars", cid + ".car"), "100=broken");
  const zip = await seed("200", "200=two");
  const fetched = t.mock.method(globalThis, "fetch", async () => {
    throw Error("fetch failed");
  });
  assert.match((await run()).error!, /fetch failed/);
  assert.ok(existsSync(zip));
  fetched.mock.mockImplementation(async () => new Response("100=one"));
  const next = await run();
  assert.equal(next.stage, "published", next.error);
  assert.equal(await readCar(dir, next.pending!.cid), "100=one,200=two");
  assert.deepEqual(inputs, [["100=one"], ["200=two"]]);
});

test("another publisher's group on Atlas is not overwritten by a newest CAR without its records", async (t) => {
  const { cfg, seed, run, network, atlas, uploads } = await makePublisher(t);
  await seed("100", "100=one");
  network.offline = true;
  assert.match((await run()).error!, /offline/);
  network.offline = false;
  atlas.pages.set("counties/AZ/pinal.json", {
    county: "pinal",
    state: "AZ",
    fips: "04021",
    groups: { county: { cid: "other", schema: "schema", tables: "tables" } },
  });
  const zip = await seed("200", "200=two");
  assert.match((await run()).error!, /set publish.allowReplace/);
  cfg.counties.pinal.publish!.allowReplace = true;
  const blocked = await run();
  assert.equal(blocked.stage, "blocked");
  assert.match(blocked.error!, /records are not in this node's newest CAR/);
  assert.ok(existsSync(zip));
  assert.equal(uploads.length, 0);
});

const PAGE = "counties/AZ/pinal.json";

/** A Mortgage group, which goes out by year. */
async function mortgages(t: TestContext) {
  const p = await makePublisher(t, false, "Mortgage");
  const { run, atlas } = p;
  const listed = () => atlas.pages.get(PAGE)!.groups.mortgage;
  const publish = async () => {
    p.uploads.length = 0;
    const s = await run();
    assert.equal(s.stage, "published", s.error);
    return s;
  };
  const merge = async (pr: string) => {
    atlas.setPrStatus(pr, "merged");
    const s = await run();
    assert.equal(s.stage, "unchanged", s.error);
    assert.equal(s.pending, undefined);
    return s;
  };
  return { ...p, listed, publish, merge };
}
const sentYears = (uploads: string[]) =>
  uploads.map((file) => (file.endsWith("/tables") ? "tables" : file));

test("a mortgage CAR goes out by year, and later only the years that changed", async (t) => {
  const { cfg, seed, publish, merge, listed, uploads, atlas, run, dir } =
    await mortgages(t);
  // The setting that once turned this off no longer does.
  Object.assign(cfg, { packageByYearGB: false });
  await seed("1", "2025-1=a");
  await seed("2", "2026-2=b");
  await seed("3", "2026-3=three");
  const split = await publish();
  assert.deepEqual(sentYears(uploads), ["2025", "2026", "tables"]);
  const { content, body } = atlas.proposals.at(-1)!;
  const group = JSON.parse(content).groups.mortgage;
  const car = "2025-1=a,2026-2=b,2026-3=three";
  const packages = fakePackages(car);
  assert.equal(group.cid, fakeList(packages));
  assert.match(body, new RegExp(`package 2026 \\| \`${packages[2026]}\``));

  // An open proposal is found by what Atlas lists, not by the CAR.
  await run();
  assert.equal(atlas.refreshed.at(-1)!.cid, group.cid);

  const { last } = await merge(split.pending!.pr);
  assert.equal(last!.cid, split.pending!.cid);
  assert.equal(listed().cid, group.cid);
  assert.equal(await readCar(dir, last!.cid), car);

  await seed("4", "2026-4=four");
  const next = await publish();
  assert.deepEqual(sentYears(uploads), ["2026", "tables"]);
  await merge(next.pending!.pr);
  assert.equal(listed().cid, fakeList(fakePackages(car + ",2026-4=four")));
});

test("a published CAR in packages goes only if IPFS has its list and every package", async (t) => {
  const { seed, publish, merge, listed, dir, hooks } = await mortgages(t);
  await seed("1", "2025-1=a");
  await seed("2", "2026-2=b");
  const { last } = await merge((await publish()).pending!.pr);
  const packages = fakePackages("2025-1=a,2026-2=b");
  const list = listed().cid;
  const asked: string[][] = [];
  hooks.onIpfs = (cids) => {
    asked.push([...cids]);
    return true;
  };
  await seed("3", "2026-3=three");
  const next = await publish();
  assert.deepEqual(asked, [[list, packages[2025], packages[2026]]]);
  assert.deepEqual(await carNames(dir), [next.pending!.cid]);
  assert.notEqual(next.pending!.cid, last!.cid);
  await merge(next.pending!.pr);
});

test("an upload that fails between two years goes on with the rest", async (t) => {
  const { seed, run, publish, uploads, faults } = await mortgages(t);
  await seed("1", "2024-1=one");
  await seed("2", "2025-2=two");
  await seed("3", "2026-3=three");
  faults.before = async (command) => {
    if (command === "upload" && uploads.length === 2) throw Error("cut off");
  };
  assert.match((await run()).error!, /cut off/);
  assert.deepEqual(uploads, ["2024", "2025"]);
  delete faults.before;
  await publish();
  assert.deepEqual(sentYears(uploads), ["2026", "tables"]);
});

test("a mortgage group without its CAR waits for a backup", async (t) => {
  const p = await mortgages(t);
  const { seed, run, publish, merge, listed, dir } = p;
  await seed("1", "2025-1=one");
  await seed("2", "2026-2=two");
  await merge((await publish()).pending!.pr);
  await seed("3", "2026-3=three");
  const { last } = await merge((await publish()).pending!.pr);
  assert.match(listed().cid, /^bafkrei/);

  const cached = join(dir, "cars", last!.cid + ".car");
  const saved = await readFile(cached);
  await rm(join(dir, "out"), { recursive: true });
  await writeFile(cached, "broken");
  const fetched = t.mock.method(globalThis, "fetch", async () => {
    throw Error("must not be asked for");
  });
  const zip = await seed("4", "2026-4=four");
  const blocked = await run();
  assert.equal(blocked.stage, "blocked");
  assert.match(blocked.error!, /cannot join those. Restore the file/);
  assert.equal(fetched.mock.callCount(), 0);
  assert.ok(existsSync(zip));
  await writeFile(cached, saved);
  await publish();
});

/** A downloaded record, as openYears finds it. */
function addRecord(
  county: ReturnType<typeof openCountyDb>,
  runId: string,
  status: "completed" | "rejected",
  archiveId = "s-" + runId,
) {
  county
    .insert(records)
    .values({
      archiveId,
      kind: "source",
      configCommit: COMMIT_A,
      sourceId: "assessor",
      runId,
      recordKey: runId,
      location: archiveId,
      sha256: "0",
      bytes: 1,
      registeredAt: 1,
    })
    .run();
  county
    .insert(steps)
    .values({
      archiveId,
      configCommit: COMMIT_A,
      consumerId: transformConsumerId("parcels", "property"),
      kind: "transform",
      datasetId: "parcels",
      transformId: "property",
      publicationGroup: "Mortgage",
      status,
      attempts: 1,
      updatedAt: 1,
    })
    .run();
}

/** One mortgage of each year, published and merged, and what IPFS serves. */
async function publishedYears(t: TestContext) {
  const p = await mortgages(t);
  t.mock.method(process, "uptime", () => 3600);
  // As the fakes count, "9999" is the only year that is not over.
  for (const year of ["2021", "2022", "2023", "9999"])
    await p.seed(year, `${year}-1=one`);
  const ipfs = { lacks: undefined as string | undefined, asked: [""] };
  p.hooks.onIpfs = (cids) => {
    ipfs.asked = [...cids];
    return !cids.includes(ipfs.lacks!);
  };
  const before = process.env.IPFS_API;
  process.env.IPFS_API = "https://rpc.filebase.io";
  t.after(() => {
    if (before === undefined) delete process.env.IPFS_API;
    else process.env.IPFS_API = before;
  });
  const { last } = await p.merge((await p.publish()).pending!.pr);
  p.uploads.length = 0;
  const lacks = async (cid = last!.cid) =>
    (await readFakeCar(join(p.dir, "cars", cid + ".car"))).lacks;
  const day = () => p.h.advanceClock(86_400_000);
  const county = openCountyDb(p.root, "04021");
  t.after(() => county.$client.close());
  const mining = (sourceId: string, progress: SourceProgress) =>
    county
      .insert(sources)
      .values({ sourceId, configCommit: COMMIT_A, progress })
      .onConflictDoUpdate({
        target: [sources.sourceId, sources.configCommit],
        set: { progress },
      })
      .run();
  mining("assessor", { mode: "list", cursor: "2020-12-31" });
  return { ...p, cid: last!.cid, ipfs, lacks, day, county, mining };
}

test("the documents of finished years go once their upload is confirmed", async (t) => {
  const p = await publishedYears(t);
  const { compact, uploads, lacks, dir, seed, publish, merge } = p;
  const link = join(dir, "out", "pinal-mortgage.car");
  assert.ok(existsSync(link));
  await compact();
  assert.deepEqual([uploads, await lacks()], [[], ["2022"]]);
  // With a second name the old file would keep its space.
  assert.ok(!existsSync(link));
  // The oldest year can still grow, and the last one is not over.
  await compact();
  await compact();
  assert.deepEqual([uploads, await lacks()], [[], ["2022", "2023"]]);

  // A build goes on from such a CAR.
  await seed("a", "9999-2=two");
  const next = await publish();
  assert.deepEqual(sentYears(uploads), ["9999", "tables"]);
  await merge(next.pending!.pr);
  assert.deepEqual(await lacks(next.pending!.cid), ["2022", "2023"]);

  // A change to one of these years needs its documents once more.
  await seed("b", "2022-2=late");
  const late = await publish();
  assert.deepEqual(sentYears(uploads), ["2022 with its documents", "tables"]);
  await merge(late.pending!.pr);
  await compact();
  assert.deepEqual(sentYears(uploads).slice(2), []);
  assert.deepEqual(await lacks(late.pending!.cid), ["2022", "2023"]);
});

test("a year with rejected records stays, unless the node may delete it", async (t) => {
  const { compact, lacks, county, cfg } = await publishedYears(t);
  addRecord(county, "2022-05-10-backfill-1", "rejected");
  await compact();
  await compact();
  assert.deepEqual(await lacks(), ["2023"]);
  const garbageCollection = {
    ...garbageCollectionConfig({}),
    dropYearsWithRejected: true,
  };
  Object.assign(cfg, { garbageCollection });
  await compact();
  assert.deepEqual(await lacks(), ["2022", "2023"]);
});

test("the documents of a year stay while the county still works on it", async (t) => {
  const { compact, lacks, day, county, mining, faults } =
    await publishedYears(t);
  const progress = { mode: "list", cursor: "2020-12-31" } as const;
  const failed = {
    date: "2022-05-10",
    run: "2022-05-10-backfill-1",
    due: 1,
    attempt: 1,
  };
  const said = t.mock.method(console, "log", () => {});
  const kept = () =>
    said.mock.calls
      .map(({ arguments: [line] }) => String(line))
      .filter((line) => line.includes(" stay: "));
  mining("assessor", { ...progress, retries: [failed] });
  day();
  await compact();
  // The next year does not wait for it.
  assert.deepEqual(await lacks(), ["2023"]);
  await compact();
  await compact();
  day();
  await compact();
  assert.deepEqual(await lacks(), ["2023"]);
  assert.deepEqual(kept(), [
    "[publish] 04021~mortgage: the documents of 2022 stay: days of assessor have to be listed again",
  ]);

  // Work that comes up while the smaller CAR is made counts too.
  mining("assessor", progress);
  faults.before = async (command, args) => {
    if (command !== "hash" || !args.includes("--drop-sources")) return;
    county
      .insert(requests)
      .values({
        sourceId: "assessor",
        configCommit: COMMIT_A,
        runId: failed.run,
        recordIndex: 1,
        recordKey: "late",
        row: "{}",
      })
      .run();
  };
  await compact();
  assert.deepEqual(await lacks(), ["2023"]);
  delete faults.before;
  await compact();
  assert.deepEqual(await lacks(), ["2023"]);
  county.delete(requests).run();
  await compact();
  assert.deepEqual(await lacks(), ["2022", "2023"]);
});

test("documents stay until everything proves that they are on IPFS", async (t) => {
  const p = await publishedYears(t);
  const { compact, lacks, day, ipfs, cfg, seed, atlas, listed } = p;
  const stays = async (why: string, cid?: string) => {
    await compact();
    assert.deepEqual(await lacks(cid), [], why);
  };
  day();
  const list = listed().cid;
  const root = fakePackages(
    "2021-1=one,2022-1=one,2023-1=one,9999-1=one",
  )[2022];
  for (const cid of [list, root]) {
    ipfs.lacks = cid;
    await stays("IPFS does not serve " + cid);
    assert.deepEqual(ipfs.asked, [list, root]);
  }
  ipfs.lacks = undefined;

  const page = atlas.pages.get(PAGE)!;
  const mortgage = page.groups.mortgage;
  page.groups.mortgage = { ...mortgage, cid: "bafkreiother" };
  await stays("the Atlas repository has another list");
  page.groups.mortgage = mortgage;

  Object.assign(cfg, { garbageCollection: { dropPublishedYears: false } });
  await stays("switched off");
  Reflect.deleteProperty(cfg, "garbageCollection");

  const uptime = t.mock.method(process, "uptime", () => 3599);
  await stays("the node may still go back to the release before");
  uptime.mock.mockImplementation(() => 3600);

  await seed("a", "9999-2=two");
  const { pending } = await p.publish();
  await stays("a proposal is open", pending!.cid);
});

test("on the node's own IPFS node documents stay until the public Atlas has them", async (t) => {
  const { compact, lacks, listed } = await publishedYears(t);
  process.env.IPFS_API = "http://127.0.0.1:5001";
  let cid = "bafkreibefore";
  const asked = t.mock.method(globalThis, "fetch", async (url: string) => {
    assert.match(url, /\/ipns\/k51\w+\?format=raw$/);
    const groups = { mortgage: { cid } };
    return Response.json({ counties: [{ fips: "04021", groups }] });
  });
  await compact();
  assert.deepEqual(await lacks(), []);
  assert.equal(asked.mock.callCount(), 1);
  cid = listed().cid;
  await compact();
  assert.deepEqual(await lacks(), ["2022"]);
});

test("a node that stops before the old CAR is replaced goes on with it", async (t) => {
  const { cid, dir, compact, lacks, day } = await publishedYears(t);
  day();
  const car = join(dir, "cars", cid + ".car");
  const before = await readFile(car);
  const catalog = (await SharedPublisherCatalog.open(dir))!;
  const { year, root } = catalog.yearsOf(catalog.packagedAs(cid)!)[1];
  const cli: Cli = async (args) => {
    if (args[0] === "hash")
      await writeFile(cliFlag(args, "--output-car"), "slim");
    return { ok: true, report: { car: { root: cid }, valid: true, root: cid } };
  };
  const stopped = dropSources(dir, cid, join(dir, "out", "x.car"), cli, {
    identity: ["loan_identifier"],
    field: "recording_date",
    year,
    replacing: async () => {
      await catalog.markYear(year, root, "dropping", Date.now());
      throw Error("stopped");
    },
  });
  await assert.rejects(stopped, /stopped/);
  assert.deepEqual(await readFile(car), before);
  assert.deepEqual(catalog.missingYears(), [year]);
  // A failure after that does not bring the documents back.
  await catalog.markYear(year, root, "failed", 0);
  assert.deepEqual(catalog.missingYears(), [year]);
  await catalog.close();
  assert.deepEqual(await readMissingYears(dir), [year]);
  assert.deepEqual(await carNames(dir), [cid]);
  await compact();
  assert.deepEqual(await lacks(), [year]);
});

test("an elephant-cli from before this option takes no CAR without documents", async () => {
  const old: Cli = async (args) => {
    if (args.includes("--missing-sources"))
      throw Error("error: unexpected argument '--missing-sources' found");
    return { ok: true, report: null };
  };
  const cli = keepFree(withoutSources(old, "recording_date", ["2022"]), {});
  await assert.rejects(cli(["hash", "--base-car", "x.car"]), /unexpected/);
  await assert.rejects(cli(["validate", "x.car"]), /unexpected/);
  assert.ok((await cli(["hash", "--input-list", "x"])).ok);
});

test("a year that could not be deleted is tried again a day later", async (t) => {
  const { compact, uploads, lacks, day, faults } = await publishedYears(t);
  const drops: string[] = [];
  faults.before = async (command, args) => {
    if (command !== "hash" || !args.includes("--drop-sources")) return;
    drops.push(cliFlag(args, "--drop-sources"));
    throw Error("Insufficient disk space");
  };
  // The next year does not wait for it.
  for (let i = 0; i < 2; i++) {
    day();
    drops.length = 0;
    for (let n = 0; n < 4; n++) await compact();
    assert.deepEqual(drops, ["2022", "2023"]);
  }
  assert.deepEqual(await lacks(), []);
  delete faults.before;
  day();
  await compact();
  assert.deepEqual([uploads, await lacks()], [[], ["2022"]]);
});

test("a change that waits keeps only its own year", async (t) => {
  const p = await publishedYears(t);
  const { compact, lacks, dir, run, seed, faults, publish, county } = p;
  const said = t.mock.method(console, "log", () => {});
  await seed("late", "2022-05-10-recent-1=late");
  // The publisher takes it, and then has no CAR with it.
  faults.before = async (command, args) => {
    if (command === "hash" && !args.includes("--drop-sources"))
      throw Error("cut off");
  };
  assert.match((await run()).error!, /cut off/);
  const catalog = (await SharedPublisherCatalog.open(dir))!;
  assert.equal(await catalog.changedInputs(), 1);
  const [source, ...others] = await catalog.changedSources();
  assert.deepEqual(others, []);
  await catalog.close();
  addRecord(county, "2022-05-10-recent-1", "completed", source);

  for (let i = 0; i < 3; i++) await compact();
  assert.deepEqual(await lacks(), ["2023"]);
  assert.ok(
    said.mock.calls.some(({ arguments: [line] }) =>
      /documents of 2022 stay: outputs are not in the CAR/.test(String(line)),
    ),
  );

  // The next build still takes it in.
  delete faults.before;
  const { pending } = await publish();
  assert.match(await readCar(dir, pending!.cid), /2022-05-10-recent-1=late/);
  assert.deepEqual(await lacks(pending!.cid), ["2023"]);
});

test("another publisher's packages are replaced only by name", async (t) => {
  const { seed, run, publish, cfg, atlas, uploads } = await mortgages(t);
  const settings = cfg.counties.pinal.publish!;
  atlas.pages.set(PAGE, {
    county: "pinal",
    state: "AZ",
    fips: "04021",
    groups: {
      mortgage: {
        cid: "bafkreiother",
        schema: "schema",
        tables: "tables",
      },
    },
  });
  await seed("1", "2026-1=one");
  assert.match(
    (await run()).error!,
    /\(bafkreiother\) this node did not publish/,
  );
  settings.allowReplace = true;
  assert.match((await run()).error!, /another publisher as packages by year/);
  assert.equal(uploads.length, 0);
  settings.replaceGroups = { Mortgage: "bafkreiother" };
  await publish();
  assert.equal(atlas.proposals.at(-1)!.replaces, "bafkreiother");
});

test("a mortgage CAR that Atlas has as one file goes out by year with its next change", async (t) => {
  const { seed, publish, merge, listed, atlas, uploads, dir } =
    await mortgages(t);
  await seed("1", "2024-1=one");
  await seed("2", "2025-2=two");
  const { last } = await merge((await publish()).pending!.pr);
  // What a node from before this published: the CAR itself, and no package.
  const db = new DatabaseSync(join(dir, "catalog.sqlite"));
  db.prepare("DELETE FROM cids WHERE cid <> ?").run(last!.cid);
  db.close();
  atlas.pages.get(PAGE)!.groups.mortgage.cid = last!.cid;
  await seed("3", "2026-3=three");
  const { pending } = await publish();
  assert.deepEqual(sentYears(uploads), ["2024", "2025", "2026", "tables"]);
  await merge(pending!.pr);
  assert.equal(
    listed().cid,
    fakeList(fakePackages("2024-1=one,2025-2=two,2026-3=three")),
  );
});

test("two published records with one key fail with a message and delete nothing", async (t) => {
  const { seed, run, zips, atlas, dir } = await publishedWithoutCar(t, {
    a: "100=one",
    b: "100=two",
  });
  const all = [...Object.values(zips), await seed("c", "200=new")];
  const proposals = atlas.proposals.length;
  for (let i = 0; i < 2; i++) {
    const failed = await run();
    assert.equal(failed.stage, "failed");
    assert.match(failed.error!, /duplicate identity/);
    for (const zip of all) assert.ok(existsSync(zip));
  }
  assert.equal(atlas.proposals.length, proposals);
  const db = new DatabaseSync(join(dir, "catalog.sqlite"));
  t.after(() => db.close());
  assert.equal(db.prepare("SELECT schema_version AS v FROM meta").get()!.v, 1);
});

test("a change that would leave out records does not replace the newest CAR", async (t) => {
  const { seed, run, faults, dir, network } = await makePublisher(t);
  await seed("100", "100=one");
  await seed("101", "101=two");
  network.offline = true;
  const { cid } = (await run()).lastBuild!;
  network.offline = false;
  assert.equal((await run()).stage, "published");
  const zip = await seed("100", "100=changed");
  for (const [fault, value, error] of [
    ["protect", "100=changed", /leaves out 1 changed records/],
    ["empty", "100=changed", /took 0 of 1 changed records/],
    ["lose", "101", /accounts for 2 of 3 records/],
  ] as const) {
    faults[fault] = value;
    const blocked = await run();
    assert.equal(blocked.stage, "blocked", fault);
    assert.match(blocked.error!, error);
    assert.ok(existsSync(zip));
    assert.deepEqual(await carNames(dir), [cid]);
    delete faults[fault];
  }
  const next = await run();
  assert.equal(next.stage, "published", next.error);
  assert.equal(await readCar(dir, next.pending!.cid), "100=changed,101=two");
});

test("a dry run or disabled cleanup keeps ZIPs, and both build on the newest CAR", async (t) => {
  const { cfg, seed, run, car, dir, inputs, mined } = await makePublisher(t);
  await seed("100", "100=one");
  const { cid } = (await run()).pending!;
  const zip = await seed("200", "200=two");
  cfg.counties.pinal.publish!.dryRun = true;
  const dry = await run();
  assert.equal(dry.stage, "dry-run", dry.error);
  assert.equal(await car(), "100=one,200=two");
  assert.deepEqual(await carNames(dir), [cid]);
  assert.ok(existsSync(zip));

  cfg.counties.pinal.publish!.dryRun = false;
  keepZips(cfg);
  const kept = await run();
  assert.equal(kept.stage, "published", kept.error);
  assert.ok(existsSync(zip));
  assert.equal(await readCar(dir, kept.pending!.cid), "100=one,200=two");
  assert.deepEqual(inputs, [["100=one"], ["200=two"], ["200=two"]]);

  Reflect.deleteProperty(cfg, "garbageCollection");
  assert.equal((await run()).stage, "unchanged");
  assert.ok(!existsSync(zip));
  assert.deepEqual(await carNames(dir), [kept.pending!.cid]);
  assert.equal((await mined())!.records, 2);
});

test("a new configuration version does not need the deleted ZIPs, and keeps every record", async (t) => {
  const { seed, run, repin, dir, atlas, inputs } = await makePublisher(t);
  await seed("100", "100=one");
  await seed("200", "200=two");
  const first = (await run()).pending!;
  // Nothing of the old version is staged now, and its proposal is closed.
  await repin(COMMIT_B, ["parcel_identifier"]);
  atlas.setPrStatus(first.pr, "closed");
  await seed("300", "300=three");
  const next = await run();
  assert.equal(next.stage, "published", next.error);
  assert.equal(
    await readCar(dir, next.pending!.cid),
    "100=one,200=two,300=three",
  );
  assert.deepEqual(inputs[1], ["300=three"]);
  assert.match(atlas.proposals[1].title, /3 records/);
});

test("the first newest CAR may start from one where two outputs share a record", async (t) => {
  const { cfg, seed, run, atlas, dir } = await makePublisher(t);
  keepZips(cfg);
  const zips: string[] = [];
  // One parcel from two sources.
  for (const [key, payload] of [
    ["100", "100=one"],
    ["bulk-100", "100=bulk"],
  ]) {
    zips.push(await seed(key, payload));
    const s = await run();
    assert.equal(s.stage, "published", s.error);
    atlas.setPrStatus(s.pending!.pr, "merged");
  }
  assert.equal((await run()).last!.slotCount, 2);
  zips.push(await seed("200", "200=two"));
  Reflect.deleteProperty(cfg, "garbageCollection");
  const next = await run();
  assert.equal(next.stage, "published", next.error);
  assert.equal(await readCar(dir, next.pending!.cid), "100=bulk,200=two");
  for (const zip of zips) assert.ok(!existsSync(zip));
});

test("the first newest CAR must hold every record of the published one", async (t) => {
  const { cfg, seed, run, atlas, faults } = await makePublisher(t);
  keepZips(cfg);
  await seed("100", "100=one");
  await seed("200", "200=two");
  atlas.setPrStatus((await run()).pending!.pr, "merged");
  assert.equal((await run()).last!.slotCount, 2);
  Reflect.deleteProperty(cfg, "garbageCollection");
  const zip = await seed("300", "300=three");
  faults.lose = "100";
  const blocked = await run();
  assert.equal(blocked.stage, "blocked");
  assert.match(blocked.error!, /accounts for 2 of 3 records/);
  assert.ok(existsSync(zip));
});

test("a damaged ZIP does not get into the first newest CAR", async (t) => {
  const { seed, run, atlas } = await makePublisher(t);
  const zip = await seed("100", "100=one");
  await writeFile(zip, "100=bad");
  const failed = await run();
  assert.match(failed.error!, /Damaged ZIP/);
  assert.equal(atlas.proposals.length, 0);
  await writeFile(zip, "100=one");
  const next = await run();
  assert.equal(next.stage, "published", next.error);
  assert.ok(!existsSync(zip));
});

for (const merged of [true, false])
  test(`records in the newest CAR go out even if a new version makes none (${merged ? "after" : "before"} the first merge)`, async (t) => {
    const { seed, run, repin, report, dir, atlas, network } =
      await makePublisher(t);
    await seed("100", "100=one");
    if (merged) atlas.setPrStatus((await run()).pending!.pr, "merged");
    await seed("200", "200=two");
    network.offline = true;
    const { cid } = (await run()).lastBuild!;
    network.offline = false;
    report.transforms = { rewritten: { dataset: "parcels" } };
    report.publications = { County: ["rewritten"] };
    await repin(COMMIT_B, ["parcel_identifier"]);
    const s = await run();
    assert.equal(s.stage, "published", s.error);
    assert.equal(s.pending!.cid, cid);
    assert.equal(await readCar(dir, cid), "100=one,200=two");
    assert.equal(s.pending!.slotCount, 2);
    atlas.setPrStatus(s.pending!.pr, "merged");
    const done = await run();
    assert.equal(done.last!.cid, cid);
    assert.equal(done.error, undefined);
  });

test("the status covers the records a waiting CAR took, also if its upload fails", async (t) => {
  const { seed, run, hooks, network, dir } = await makePublisher(t);
  await seed("100", "100=one");
  let late = "";
  hooks.beforeRun = async (_service, _key, name) => {
    if (name === "upload-artifacts") late ||= await seed("200", "200=two");
  };
  slowUploads(t);
  network.offline = true;
  const failed = await run();
  assert.match(failed.error!, /offline/);
  assert.deepEqual(await carNames(dir), [failed.lastBuild!.cid]);
  assert.deepEqual(
    [failed.pinCursor, failed.counts.activeSlots, failed.lastBuild!.pinCursor],
    [2, 2, 2],
  );
  assert.equal(failed.counts.ingestedWorks, 2);
  network.offline = false;
  const s = await run();
  assert.equal(s.pending!.cid, failed.lastBuild!.cid, s.error);
});

test("a change left out of a CAR built before the first newest one is blocked too", async (t) => {
  const { cfg, seed, run, atlas, faults, dir } = await makePublisher(t);
  keepZips(cfg);
  await seed("100", "100=one");
  atlas.setPrStatus((await run()).pending!.pr, "merged");
  await seed("200", "200=two");
  assert.equal((await run()).stage, "published");
  Reflect.deleteProperty(cfg, "garbageCollection");
  // The open proposal still keeps the first newest CAR away.
  const changed = await seed("100", "100=changed");
  await seed("300", "300=three");
  faults.protect = "100=changed";
  const blocked = await run();
  assert.equal(blocked.stage, "blocked", blocked.error);
  assert.match(blocked.error!, /leaves out 1 changed records/);
  assert.ok(existsSync(changed));
  delete faults.protect;
  const s = await run();
  assert.equal(s.stage, "published", s.error);
  assert.equal(
    await readCar(dir, s.pending!.cid),
    "100=changed,200=two,300=three",
  );
});

test("a restart right after the proposal of an older file does not lose that proposal", async (t) => {
  const p = await makePublisher(t);
  await p.seed("100", "100=one");
  p.atlas.setPrStatus((await p.run()).pending!.pr, "merged");
  await p.seed("200", "200=two");
  p.network.offline = true;
  const { cid } = (await p.run()).lastBuild!;
  p.network.offline = false;
  await p.seed("300", "300=three");
  const resume = await crashedPass(p, "afterRun", "propose-pr");
  const s = await resume();
  assert.equal(s.stage, "published", s.error);
  assert.equal(s.pending!.cid, cid);
  assert.equal(s.pending!.slotCount, 2);
  p.atlas.setPrStatus(s.pending!.pr, "merged");
  const next = await p.run();
  assert.equal(next.stage, "published", next.error);
  assert.equal(next.last!.cid, cid);
  assert.equal(next.pending!.slotCount, 3);
});

test("a file proposed again under a version that makes no records still counts its own", async (t) => {
  const { seed, run, repin, report, atlas, mined } = await makePublisher(t);
  await seed("100", "100=one");
  const first = (await run()).pending!;
  atlas.setPrStatus(first.pr, "closed");
  const { transforms, publications } = report;
  report.transforms = { rewritten: { dataset: "parcels" } };
  report.publications = { County: ["rewritten"] };
  await repin(COMMIT_B, ["parcel_identifier"]);
  const again = await run();
  assert.equal(again.pending!.cid, first.cid, again.error);
  assert.equal(again.pending!.slotCount, 1);
  atlas.setPrStatus(again.pending!.pr, "merged");
  await run();
  Object.assign(report, { transforms, publications });
  await repin(COMMIT_A, ["parcel_identifier"]);
  const back = await run();
  assert.equal(back.stage, "unchanged", back.error);
  assert.equal(back.counts.publishedSlots, 1);
  assert.equal((await mined())!.published, 1);
});

test("a waiting CAR whose update failed is still updated before its upload", async (t) => {
  const { seed, run, hooks, faults, uploads, dir } = await makePublisher(t);
  await seed("100", "100=one");
  hooks.beforeRun = async (_service, _key, name) => {
    if (name !== "upload-artifacts") return;
    delete hooks.beforeRun;
    await seed("200", "200=two");
    faults.crashAt = "hash+";
  };
  slowUploads(t);
  const failed = await run();
  assert.match(failed.error!, /crash/);
  assert.equal(uploads.length, 0);
  delete faults.crashAt;
  const s = await run();
  assert.equal(s.stage, "published", s.error);
  assert.equal(await readCar(dir, s.pending!.cid), "100=one,200=two");
});

for (const state of ["open", "merged"] as const)
  test(`a waiting CAR whose update equals the ${state} proposal needs no upload`, async (t) => {
    const { seed, run, hooks, uploads, atlas } = await makePublisher(t);
    await seed("100", "100=one");
    const { pr, cid } = (await run()).pending!;
    atlas.setPrStatus(pr, state);
    await seed("100", "100=two");
    hooks.beforeRun = async (_service, _key, name) => {
      if (name !== "upload-artifacts") return;
      delete hooks.beforeRun;
      await seed("100", "100=one", 1);
    };
    slowUploads(t);
    const s = await run();
    assert.equal(s.stage, "unchanged", s.error);
    assert.equal(s.error, undefined);
    assert.equal((state === "open" ? s.pending : s.last)!.cid, cid);
    assert.equal(uploads.length, 2);
    assert.deepEqual(
      [s.pinCursor, s.lastBuild!.pinCursor, s.lastBuild!.records],
      [3, 3, 1],
    );
    const idle = await run();
    assert.equal(idle.stage, "unchanged", idle.error);
    assert.equal(idle.lastBuild!.records, 1);
  });

/** A new configuration version whose records come from another transform. */
async function rewriteTransform(p: Awaited<ReturnType<typeof makePublisher>>) {
  p.report.transforms = { rewritten: { dataset: "parcels" } };
  p.report.publications = { County: ["rewritten"] };
  await p.repin(COMMIT_B, ["parcel_identifier"]);
}

test("an old version of this node on Atlas is not overwritten by a newest CAR without its records", async (t) => {
  const p = await makePublisher(t);
  keepZips(p.cfg);
  await p.seed("100", "100=one");
  const first = (await p.run()).pending!;
  p.atlas.setPrStatus(first.pr, "merged");
  const pages = structuredClone([...p.atlas.pages]);
  p.atlas.pages.clear();
  p.atlas.setPrStatus(first.pr, "closed");
  Reflect.deleteProperty(p.cfg, "garbageCollection");
  await rewriteTransform(p);
  await p.seed("200", "200=two", undefined, "rewritten");
  const s = await p.run();
  assert.equal(await readCar(p.dir, s.pending!.cid), "200=two", s.error);
  // The closed proposal gets on Atlas after all.
  for (const [path, page] of pages) p.atlas.pages.set(path, page);
  const zip = await p.seed("300", "300=three", undefined, "rewritten");
  const blocked = await p.run();
  assert.equal(blocked.stage, "blocked", blocked.error);
  assert.match(blocked.error!, /records are not in this node's newest CAR/);
  assert.ok(existsSync(zip));
  assert.equal(p.atlas.proposals.length, 2);
});

test("the first newest CAR may start from an old version of this node on Atlas", async (t) => {
  const p = await makePublisher(t);
  keepZips(p.cfg);
  await p.seed("100", "100=one");
  const first = (await p.run()).pending!;
  p.atlas.setPrStatus(first.pr, "merged");
  p.atlas.setPrStatus(first.pr, "closed");
  Reflect.deleteProperty(p.cfg, "garbageCollection");
  await rewriteTransform(p);
  for (const [key, payload] of [
    ["200", "200=two"],
    ["300", "300=three"],
  ]) {
    await p.seed(key, payload, undefined, "rewritten");
    assert.equal((await p.run()).stage, "published");
  }
  const { cid } = (await p.run()).pending!;
  assert.equal(await readCar(p.dir, cid), "100=one,200=two,300=three");
});

test("records of an earlier version count as published once a CAR with them is", async (t) => {
  const p = await makePublisher(t);
  await p.seed("100", "100=one");
  p.atlas.setPrStatus((await p.run()).pending!.pr, "closed");
  const { transforms, publications } = p.report;
  await rewriteTransform(p);
  await p.seed("200", "200=two", undefined, "rewritten");
  const both = (await p.run()).pending!;
  assert.equal(await readCar(p.dir, both.cid), "100=one,200=two");
  assert.equal(both.slotCount, 2);
  Object.assign(p.report, { transforms, publications });
  await p.repin(COMMIT_A, ["parcel_identifier"]);
  // First its proposal is open, then it is merged.
  for (const status of ["open", "merged"] as const) {
    p.atlas.setPrStatus(both.pr, status);
    const s = await p.run();
    assert.equal(s.stage, "unchanged", s.error);
    assert.equal((status === "open" ? s.pending : s.last)!.cid, both.cid);
    assert.deepEqual(await p.mined(), {
      records: 1,
      published: 1,
      pinCursor: 2,
    });
  }
});

test("the output of a failed build does not take the space of the next one", async (t) => {
  const { cfg, seed, run, faults, dir } = await makePublisher(t);
  await seed("100", "100=one");
  assert.equal((await run()).stage, "published");
  await seed("200", "200=two");
  faults.crashAt = "export-tables";
  assert.match((await run()).error!, /crash/);
  assert.ok(existsSync(join(dir, "out", "pinal-county.car")));
  Object.assign(cfg, noSpace);
  assert.match((await run()).error!, /Insufficient disk space/);
  assert.ok(!existsSync(join(dir, "out", "pinal-county.car")));
});

/** A merged CAR of v0.1.281, which left a change out without a word. */
async function mergedWithoutChange(t: TestContext) {
  const p = await makePublisher(t);
  keepZips(p.cfg);
  await p.seed("100", "100=one");
  await p.seed("200", "200=two");
  p.atlas.setPrStatus((await p.run()).pending!.pr, "merged");
  await p.run();
  const left = await p.seed("100", "100=changed");
  await p.seed("300", "300=three");
  // What the CLI reports, without what v0.1.281 did not look at.
  p.faults.protect = "100=changed";
  p.faults.silent = true;
  const s = await p.run();
  assert.equal(
    await readCar(p.dir, s.pending!.cid),
    "100=one,200=two,300=three",
  );
  p.faults.silent = false;
  const db = new DatabaseSync(join(p.dir, "catalog.sqlite"));
  db.exec("ALTER TABLE car_builds DROP COLUMN accounted");
  db.close();
  p.atlas.setPrStatus(s.pending!.pr, "merged");
  Reflect.deleteProperty(p.cfg, "garbageCollection");
  return { ...p, left };
}

for (const more of [true, false])
  test(`a change that v0.1.281 left out is not deleted${more ? " with the next version" : ""}`, async (t) => {
    const { seed, run, faults, left, dir, atlas } =
      await mergedWithoutChange(t);
    if (more) await seed("400", "400=four");
    for (let pass = 0; pass < 2; pass++) {
      const blocked = await run();
      assert.equal(blocked.stage, "blocked", blocked.error);
      assert.match(blocked.error!, /leaves out 1 changed records/);
      assert.ok(existsSync(left));
    }
    delete faults.protect;
    const s = await run();
    assert.equal(s.stage, "published", s.error);
    assert.equal(
      await readCar(dir, s.pending!.cid),
      "100=changed,200=two,300=three" + (more ? ",400=four" : ""),
    );
    assert.ok(!existsSync(left));
    atlas.setPrStatus(s.pending!.pr, "merged");
    assert.equal((await run()).stage, "unchanged");
  });

test("a merged CAR of v0.1.281 becomes the newest CAR once its ZIPs are checked", async (t) => {
  const p = await makePublisher(t);
  keepZips(p.cfg);
  const zips = [await p.seed("100", "100=one"), await p.seed("200", "200=two")];
  p.atlas.setPrStatus((await p.run()).pending!.pr, "merged");
  zips.push(await p.seed("100", "100=changed"));
  const { cid, pr } = (await p.run()).pending!;
  const db = new DatabaseSync(join(p.dir, "catalog.sqlite"));
  db.exec("ALTER TABLE car_builds DROP COLUMN accounted");
  db.close();
  p.atlas.setPrStatus(pr, "merged");
  // An earlier version lost its ZIP already.
  await rm(zips[1]);
  Reflect.deleteProperty(p.cfg, "garbageCollection");
  const s = await p.run();
  assert.equal(s.stage, "unchanged", s.error);
  assert.equal(s.last!.cid, cid);
  assert.deepEqual(p.inputs.at(-1), ["100=changed"]);
  // Nothing proves that the CAR before had the replaced one.
  assert.deepEqual(
    zips.map((zip) => existsSync(zip)),
    [true, false, false],
  );
  assert.equal(p.atlas.proposals.length, 2);
  assert.equal((await p.run()).stage, "unchanged");
  assert.equal(p.inputs.length, 3);
});

test("a record that returns to its published version replaces the open proposal", async (t) => {
  const { seed, run, atlas, network } = await makePublisher(t);
  await seed("100", "100=one");
  const live = (await run()).pending!;
  atlas.setPrStatus(live.pr, "merged");
  await seed("100", "100=two");
  const proposed = (await run()).pending!;
  await seed("100", "100=one", 1);
  network.offline = true;
  assert.match((await run()).error!, /offline/);
  network.offline = false;
  const s = await run();
  assert.equal(s.stage, "published", s.error);
  assert.equal(s.pending!.pr, proposed.pr);
  assert.equal(s.pending!.cid, live.cid);
});

test("a restart does not shorten the time a CAR has waited", async (t) => {
  const p = await makePublisher(t);
  await p.seed("100", "100=one");
  const resume = await crashedPass(p, "beforeRun", "upload-artifacts");
  await p.seed("200", "200=two");
  const later = Date.now() + 2 * 3600_000;
  t.mock.method(Date, "now", () => later);
  const s = await resume();
  assert.equal(await readCar(p.dir, s.pending!.cid), "100=one,200=two");
});

test("the status covers the records of a failed update of a waiting CAR", async (t) => {
  const { seed, run, hooks, faults, mined } = await makePublisher(t);
  await seed("100", "100=one");
  hooks.beforeRun = async (_service, _key, name) => {
    if (name !== "upload-artifacts") return;
    delete hooks.beforeRun;
    await seed("200", "200=two");
    faults.crashAt = "hash+";
  };
  slowUploads(t);
  const failed = await run();
  assert.match(failed.error!, /crash/);
  assert.deepEqual([failed.pinCursor, failed.counts.activeSlots], [2, 2]);
  assert.equal(failed.lastBuild!.records, 1);
  assert.equal((await mined())!.pinCursor, 2);
});

for (const others of ["kept", "gone"] as const)
  test(`a left-out change stays even if its output now has another key (other ZIPs ${others})`, async (t) => {
    const p = await mergedWithoutChange(t);
    const other = await p.seed("100", "101=other");
    if (others === "gone")
      for (const [key, value] of [
        ["200", "200=two"],
        ["300", "300=three"],
      ])
        await rm(await p.seed(key, value));
    const s = await p.run();
    assert.equal(s.stage, "published", s.error);
    assert.equal(
      await readCar(p.dir, s.pending!.cid),
      "100=one,101=other,200=two,300=three",
    );
    assert.ok(!existsSync(other));
    assert.equal(await readFile(p.left, "utf8"), "100=changed");
    await p.seed("400", "400=four");
    assert.equal((await p.run()).stage, "published");
    assert.equal(await readFile(p.left, "utf8"), "100=changed");
    p.atlas.setPrStatus(s.pending!.pr, "merged");
    assert.equal((await p.run()).stage, "unchanged");
    assert.ok(existsSync(p.left));
  });

test("a left-out change stays if it was replaced while cleanup was off", async (t) => {
  const p = await mergedWithoutChange(t);
  keepZips(p.cfg);
  await p.seed("100", "101=other");
  p.atlas.setPrStatus((await p.run()).pending!.pr, "merged");
  Reflect.deleteProperty(p.cfg, "garbageCollection");
  const s = await p.run();
  assert.equal(s.stage, "unchanged", s.error);
  assert.ok(existsSync(p.left));
});

for (const upgraded of [false, true])
  test(`an older version whose place in the CAR is not proven never replaces the newer one${upgraded ? " after an upgrade between two parts" : ""}`, async (t) => {
    const p = await makePublisher(t);
    const { cfg, seed, run, atlas, dir, report, repin } = p;
    keepZips(cfg);
    const old = await seed("100", "100=old");
    const { pr } = (await run()).pending!;
    const db = new DatabaseSync(join(dir, "catalog.sqlite"));
    t.after(() => db.close());
    db.exec("ALTER TABLE car_builds DROP COLUMN accounted");
    atlas.setPrStatus(pr, "merged");
    Reflect.deleteProperty(cfg, "garbageCollection");
    await seed("100", "100=new");
    const proposed = (await run()).pending!;
    if (upgraded) {
      // Releases before this one did not note the old version.
      db.exec(`DELETE FROM car_inputs WHERE id IN
               (SELECT published_work_id FROM slots)`);
      inParts(cfg, 1);
    }
    atlas.setPrStatus(proposed.pr, "closed");
    await seed("200", "200=other");
    if (upgraded) await seed("100", "100=latest");
    const next = await run();
    if (upgraded) assert.equal(next.stage, "idle", next.error);
    else atlas.setPrStatus(next.pending!.pr, "closed");
    report.transforms = { rewritten: { dataset: "parcels" } };
    report.publications = { County: ["rewritten"] };
    await repin(COMMIT_B, ["parcel_identifier"]);
    await seed("300", "300=third", undefined, "rewritten");
    const s = await allParts(run);
    assert.equal(s.stage, "published", s.error);
    const records = ["100=new", "200=other", "300=third"];
    assert.equal(await readCar(dir, s.pending!.cid), records.join());
    assert.deepEqual(listedIn(db, s.pending!.cid), records.map(sha256).sort());
    assert.ok(existsSync(old));
  });

test("a ZIP that was not there when its CAR was checked stays if it comes back", async (t) => {
  const p = await mergedWithoutChange(t);
  delete p.faults.protect;
  await rename(p.left, p.left + ".away");
  await p.seed("400", "400=four");
  const db = new DatabaseSync(join(p.dir, "catalog.sqlite"));
  t.after(() => db.close());
  db.exec(`CREATE TRIGGER crash BEFORE INSERT ON attempts
           BEGIN SELECT RAISE(ABORT, 'crash'); END`);
  assert.match((await p.run()).error!, /crash/);
  db.exec("DROP TRIGGER crash");
  await rename(p.left + ".away", p.left);
  const s = await p.run();
  assert.equal(s.stage, "published", s.error);
  assert.ok(existsSync(p.left));
});

test("a crash right after the newest CAR is saved does not lose its record list", async (t) => {
  const p = await makePublisher(t);
  await p.run();
  const db = new DatabaseSync(join(p.dir, "catalog.sqlite"));
  t.after(() => db.close());
  const zip = await p.seed("100", "100=one");
  // The CAR and the start of its list are saved together or not at all.
  db.exec(`CREATE TRIGGER crash BEFORE UPDATE OF op_json ON meta
           WHEN NEW.op_json LIKE '%snapshot-attempt%'
           BEGIN SELECT RAISE(ABORT, 'crash'); END`);
  assert.match((await p.run()).error!, /crash/);
  db.exec("DROP TRIGGER crash");
  const version = db.prepare("SELECT schema_version AS v FROM meta").get()!.v;
  assert.equal(version, 1);
  assert.ok(existsSync(zip));
  db.exec(`CREATE TRIGGER crash BEFORE INSERT ON attempts
           BEGIN SELECT RAISE(ABORT, 'crash'); END`);
  assert.match((await p.run()).error!, /crash/);
  db.exec("DROP TRIGGER crash");
  await rewriteTransform(p);
  const s = await p.run();
  assert.equal(s.stage, "published", s.error);
  assert.equal(await readCar(p.dir, s.pending!.cid), "100=one");
  assert.equal(s.pending!.slotCount, 1);
});

test("compact confirms a merged PR and prunes superseded CARs without building or advancing lastAttempt", async (t) => {
  const p = await makePublisher(t);
  await p.seed("100", "100=one");
  const first = await p.run();
  assert.equal(first.stage, "published", first.error);
  p.atlas.setPrStatus(first.pending!.pr, "merged");

  await p.seed("200", "200=two");
  const second = await p.run();
  assert.equal(second.stage, "published", second.error);
  assert.deepEqual(
    await carNames(p.dir),
    [first.pending!.cid, second.pending!.cid].sort(),
  );

  // Merge PR #2, advance the clock, and seed a new record that a full publish would ingest and build.
  p.atlas.setPrStatus(second.pending!.pr, "merged");
  const pendingZip = await p.seed("300", "300=three");
  const buildsBefore = p.inputs.length;
  const uploadsBefore = p.uploads.length;
  p.h.advanceClock(60_000);

  const after = await p.compact();
  assert.equal(after.pending, undefined);
  assert.equal(after.last?.pr, second.pending!.pr);
  assert.equal(after.last?.cid, second.pending!.cid);
  assert.equal(after.counts.pendingSlots, 0);
  assert.equal(after.pinCursor, second.pinCursor);
  assert.equal(after.lastAttempt, second.lastAttempt);
  assert.equal(after.updatedAt, second.lastAttempt! + 60_000);
  assert.equal(p.inputs.length, buildsBefore);
  assert.equal(p.uploads.length, uploadsBefore);
  assert.deepEqual(await carNames(p.dir), [second.pending!.cid]);
  assert.ok(existsSync(pendingZip));
});

test("compact reclaims superseded CARs and confirmed ZIPs while a group is paused in ingesting without disturbing in-flight ingest", async (t) => {
  const p = await makePublisher(t);
  await p.seed("100", "100=one");
  const first = await p.run();
  p.atlas.setPrStatus(first.pending!.pr, "merged");

  keepZips(p.cfg);
  const zip2 = await p.seed("200", "200=two");
  const second = await p.run();
  assert.equal(second.stage, "published", second.error);
  p.atlas.setPrStatus(second.pending!.pr, "merged");

  // Seed >100,000 outputs so the next publish run confirms PR #2 and pauses in stage="ingesting" before Step 3.
  const seeded = await seedValidatedOutput({
    root: p.root,
    recordKey: "300",
    payload: "300=three",
    runId: "300=three",
  });
  addUnplanned(p.root, seeded);

  Reflect.deleteProperty(p.cfg, "garbageCollection");
  const ingesting = await p.run();
  assert.equal(ingesting.stage, "ingesting");
  assert.equal(ingesting.pending, undefined);
  assert.equal(ingesting.last?.cid, second.pending!.cid);
  assert.equal((await carNames(p.dir)).length, 2);
  assert.ok(existsSync(zip2));

  const mid = await p.compact();
  assert.equal(mid.stage, "ingesting");
  assert.equal(mid.pinCursor, ingesting.pinCursor);
  assert.deepEqual(await carNames(p.dir), [second.pending!.cid]);
  assert.ok(!existsSync(zip2));

  const finished = await p.run();
  assert.equal(finished.stage, "published", finished.error);
  assert.equal(
    await readCar(p.dir, finished.pending!.cid),
    "100=one,200=two,300=three",
  );
});

test("compact promotes a merged v0.1.281 PR and prunes its old CAR without deleting unchecked ZIPs", async (t) => {
  const p = await makePublisher(t);
  keepZips(p.cfg);
  const zip1 = await p.seed("100", "100=one");
  const first = await p.run();
  p.atlas.setPrStatus(first.pending!.pr, "merged");

  const zip2 = await p.seed("200", "200=two");
  const second = await p.run();
  const db = new DatabaseSync(join(p.dir, "catalog.sqlite"));
  db.exec("ALTER TABLE car_builds DROP COLUMN accounted");
  db.close();
  p.atlas.setPrStatus(second.pending!.pr, "merged");
  Reflect.deleteProperty(p.cfg, "garbageCollection");

  const after = await p.compact();
  assert.equal(after.pending, undefined);
  assert.equal(after.last?.cid, second.pending!.cid);
  assert.deepEqual(await carNames(p.dir), [second.pending!.cid]);
  assert.ok(existsSync(zip1));
  assert.ok(existsSync(zip2));
});

test("compact leaves publish status untouched on transient Atlas errors, respects dry-run/GC dry-run, and always delivers fromFleet completion", async (t) => {
  const p = await makePublisher(t);
  await p.seed("100", "100=one");
  const first = await p.run();
  p.atlas.setPrStatus(first.pending!.pr, "merged");
  await p.seed("200", "200=two");
  const second = await p.run();
  p.atlas.setPrStatus(second.pending!.pr, "merged");

  p.h.sent.length = 0;

  // Transient Atlas outage: status untouched, completion still sent with lease.
  const origStatus = p.atlas.atlas.status;
  p.atlas.atlas.status = async () => {
    throw Error("GitHub 502");
  };
  const afterErr = await p.compact({ fromFleet: true, lease: 111 });
  assert.equal(afterErr.stage, "published");
  assert.equal(afterErr.pending?.pr, second.pending!.pr);
  assert.equal(afterErr.error, undefined);
  assert.equal(afterErr.retryAttempt, undefined);
  assert.equal(afterErr.nextRetryAt, undefined);
  p.atlas.atlas.status = origStatus;

  // Early returns (fence mismatch, dryRun) still deliver fromFleet completion.
  await p.compact({ fromFleet: true, lease: 222, expectedOwner: "other" });
  p.cfg.counties.pinal.publish!.dryRun = true;
  const afterDry = await p.compact({ fromFleet: true, lease: 333 });
  assert.equal(afterDry.pending?.pr, second.pending!.pr);
  p.cfg.counties.pinal.publish!.dryRun = false;

  // GC dry-run confirms merge without pruning superseded CAR, then re-enabling GC prunes it.
  keepZips(p.cfg);
  const afterGcDry = await p.compact({ fromFleet: true, lease: 444 });
  assert.equal(afterGcDry.pending, undefined);
  assert.equal(afterGcDry.last?.cid, second.pending!.cid);
  assert.equal((await carNames(p.dir)).length, 2);

  Reflect.deleteProperty(p.cfg, "garbageCollection");
  await p.compact({ fromFleet: true, lease: 555 });
  assert.deepEqual(await carNames(p.dir), [second.pending!.cid]);
  assert.deepEqual(
    p.h.sent
      .filter(
        (s) => s.to === "HarvestFleet" && s.method === "sharedCompactDone",
      )
      .map((s) => s.input),
    [111, 222, 333, 444, 555].map((lease) => ({
      pubKey: "04021~county",
      lease,
    })),
  );
});

test("compact and execute keep Atlas client creation inside durable steps, protect stale/missing catalog state, and sync activeSlots on closed PR during ingest", async (t) => {
  // 1a. Missing pending_json with an open PR in Restate must fail closed in compact-storage
  // and leave the entire CAR inventory untouched (including bagustale.car).
  const p = await makePublisher(t);
  keepZips(p.cfg);
  await p.seed("100", "100=one");
  const first = await p.run();
  const db1 = new DatabaseSync(join(p.dir, "catalog.sqlite"));
  db1.exec("UPDATE meta SET pending_json = NULL WHERE id = 1");
  await writeFile(join(p.dir, "cars", "bagustale.car"), "100=one");
  const beforeMissing = await carNames(p.dir);
  Reflect.deleteProperty(p.cfg, "garbageCollection");
  await p.compact();
  assert.deepEqual(await carNames(p.dir), beforeMissing);

  // 1b. A stale catalog whose pending_json names an earlier CID than Restate must fail closed
  // across open, closed, and merged PRs on both compact and run (even when lastBuild differs).
  db1
    .prepare("UPDATE meta SET pending_json = ? WHERE id = 1")
    .run(JSON.stringify({ ...first.pending!, cid: "baguoldcar" }));
  db1.close();
  p.h.stores.get("SharedPublisher::04021~county")!.set("status", {
    ...first,
    lastBuild: { ...first.lastBuild!, cid: "baguotherbuild" },
  });
  for (const prStatus of ["open", "closed", "merged"] as const) {
    p.atlas.setPrStatus(first.pending!.pr, prStatus);
    const afterStale = await p.compact();
    assert.equal(afterStale.pending?.cid, first.pending!.cid);
    assert.deepEqual(await carNames(p.dir), beforeMissing);
  }
  p.atlas.setPrStatus(first.pending!.pr, "open");
  const blockedRun = await p.run();
  assert.equal(blockedRun.stage, "blocked");
  assert.match(blockedRun.error!, /pending CAR disagrees/);
  assert.deepEqual(await carNames(p.dir), beforeMissing);

  // 1c. Recoverable proposal updates (open PR + repin/failed upload, merged PR, and concurrent merge+PR2),
  // foreign-CID replay, restored-catalog unuploaded CAR protection, and recovered merged attempts.
  const pRec = await makePublisher(t);
  await pRec.seed("100", "100=one");
  const recV1 = await pRec.run();
  await pRec.seed("200", "200=two");
  const recV2 = await pRec.run();
  assert.equal(recV2.pending!.pr, recV1.pending!.pr);
  const recStore = pRec.h.stores.get("SharedPublisher::04021~county")!;
  // Open PR syncs SQLite-ahead pending into Restate before a repin + failed upload drops lastUpload.
  recStore.set("status", { ...recV2, pending: recV1.pending });
  const syncedOpen = await pRec.compact();
  assert.equal(syncedOpen.pending?.cid, recV2.pending!.cid);
  await pRec.repin(COMMIT_B, ["parcel_identifier"]);
  pRec.network.offline = true;
  await pRec.seed("300", "300=three");
  const failedUp = await pRec.run();
  assert.equal(failedUp.stage, "failed");
  pRec.network.offline = false;
  pRec.atlas.setPrStatus(recV1.pending!.pr, "merged");
  const promotedAfterRepin = await pRec.compact();
  assert.equal(promotedAfterRepin.pending, undefined);
  assert.equal(promotedAfterRepin.last?.cid, recV2.pending!.cid);

  // Merged PR with SQLite ahead (same PR + lastUpload) AND concurrent merge(PR1)+commit(PR2) both recover.
  const pRec2 = await makePublisher(t);
  await pRec2.seed("100", "100=one");
  const m1 = await pRec2.run();
  pRec2.atlas.setPrStatus(m1.pending!.pr, "merged");
  await pRec2.seed("200", "200=two");
  const m2 = await pRec2.run();
  assert.notEqual(m2.pending!.pr, m1.pending!.pr);
  // Crash before Restate saw PR1 merged and PR2 committed: SQLite has last=m1, pending=m2.
  pRec2.h.stores.get("SharedPublisher::04021~county")!.set("status", {
    ...m2,
    last: undefined,
    pending: m1.pending,
  });
  const recoveredPair = await pRec2.compact();
  assert.equal(recoveredPair.last?.pr, m1.pending!.pr);
  assert.equal(recoveredPair.pending?.pr, m2.pending!.pr);

  // Recovered merged attempt ahead of Restate s.last (interrupted before saveBuild) never permanently blocks.
  pRec2.atlas.setPrStatus(m2.pending!.pr, "merged");
  const m2Merged = await pRec2.compact();
  pRec2.h.stores.get("SharedPublisher::04021~county")!.set("status", {
    ...m2Merged,
    last: m2.last,
  });
  await pRec2.seed("300", "300=three");
  const m3 = await pRec2.run();
  assert.equal(m3.stage, "published", m3.error);
  // A reused PR URL matching meta.last.pr must still promote the newer pending CID (not short-circuit).
  const dbRec = new DatabaseSync(join(pRec2.dir, "catalog.sqlite"));
  dbRec
    .prepare("UPDATE meta SET last_json = ? WHERE id = 1")
    .run(JSON.stringify({ ...m3.last!, pr: m3.pending!.pr }));
  dbRec.close();
  pRec2.h.stores.get("SharedPublisher::04021~county")!.set("status", {
    ...m3,
    last: { ...m3.last!, pr: m3.pending!.pr },
  });
  pRec2.atlas.setPrStatus(m3.pending!.pr, "merged");
  const m3Merged = await pRec2.compact();
  assert.equal(m3Merged.pending, undefined);
  assert.equal(m3Merged.last?.cid, m3.pending!.cid);

  // Stale catalog backup restored after ingesting B (before commitNewestCar) fails closed and keeps cars/B.car and out/.
  for (const step of ["export-tables", "upload"]) {
    const pBack = await makePublisher(t);
    await pBack.seed("100", "100=one");
    const b1 = await pBack.run();
    pBack.atlas.setPrStatus(b1.pending!.pr, "merged");
    await pBack.compact();
    await pBack.seed("200", "200=two");
    let backup!: Buffer;
    pBack.hooks.beforeRun = async (_svc, _key, name) => {
      if (name === "build-snapshot")
        backup = await readFile(join(pBack.dir, "catalog.sqlite"));
    };
    pBack.faults.crashAt = step;
    const b2Failed = await pBack.run();
    delete pBack.hooks.beforeRun;
    assert.equal(b2Failed.stage, "failed");
    assert.ok((await carNames(pBack.dir)).includes(b2Failed.lastBuild!.cid));
    await writeFile(join(pBack.dir, "catalog.sqlite"), backup);
    delete pBack.faults.crashAt;
    const b2Blocked = await pBack.run();
    assert.equal(b2Blocked.stage, "blocked");
    assert.match(b2Blocked.error!, /latest build CAR/);
    assert.ok((await carNames(pBack.dir)).includes(b2Failed.lastBuild!.cid));
    assert.ok(existsSync(join(pBack.dir, "out", "pinal-county.car")));
  }

  // Foreign-CID resolution clears pending and replays idempotently after pending_json is gone.
  const pFor = await makePublisher(t);
  await pFor.seed("100", "100=one");
  const forV1 = await pFor.run();
  pFor.atlas.setPrStatus(forV1.pending!.pr, "merged");
  pFor.atlas.pages.get("counties/AZ/pinal.json")!.groups.county.cid =
    "baguforeigncid";
  const forId = "SharedPublisher::04021~county";
  const savedFor = structuredClone(pFor.h.stores.get(forId)!);
  const resolved = await pFor.compact();
  assert.equal(resolved.pending, undefined);
  pFor.h.stores.set(forId, savedFor);
  const replayed = await pFor.compact();
  assert.equal(replayed.pending, undefined);

  // 2. Closed PR during a paused ingest after a pin switch clears pending and syncs counts.activeSlots.
  const p2 = await makePublisher(t);
  await p2.seed("100", "100=one");
  const v1 = await p2.run();
  assert.equal(v1.counts.activeSlots, 1);
  const countyDb = new DatabaseSync(join(p2.root, "counties", "04021.sqlite"));
  countyDb.exec("DELETE FROM publications");
  countyDb.close();
  await p2.repin(COMMIT_B, ["parcel_identifier"]);
  const seeded = await seedValidatedOutput({
    root: p2.root,
    recordKey: "200",
    payload: "200=two",
    runId: "200=two",
    configCommit: COMMIT_B,
    generation: p2.cfg.counties.pinal.generation,
  });
  addUnplanned(p2.root, seeded);
  const paused = await p2.run();
  assert.equal(paused.stage, "ingesting");
  assert.equal(paused.pending?.pr, v1.pending!.pr);
  assert.equal(paused.counts.activeSlots, 2);
  p2.atlas.setPrStatus(v1.pending!.pr, "closed");
  const afterClose = await p2.compact();
  assert.equal(afterClose.stage, "ingesting");
  assert.equal(afterClose.pending, undefined);
  assert.equal(afterClose.counts.activeSlots, 1);

  // 3. Missing ATLAS_GITHUB_TOKEN stays inside durable step boundaries on compact, execute, and replay.
  const prevToken = process.env.ATLAS_GITHUB_TOKEN;
  t.after(() => {
    if (prevToken === undefined) delete process.env.ATLAS_GITHUB_TOKEN;
    else process.env.ATLAS_GITHUB_TOKEN = prevToken;
  });
  delete process.env.ATLAS_GITHUB_TOKEN;

  const root = await tmpRoot(t, "no-token-compact-");
  const list = join(root, "list.csv");
  await writeFile(list, "parcel_id\n100\n");
  const hooks: HarnessHooks = {};
  const { h, runtime } = await setupSharedNode(
    root,
    "pinal",
    pinalCountyCfg(list),
    fakePublishCli(p.report).cli,
    hooks,
  );
  t.after(() => runtime.close());
  await reconcile(h);

  const pub = ["SharedPublisher", "04021~county"] as const;
  const id = pub.join("::");
  h.stores.set(id, new Map([["status", first]]));

  // Compact with pending PR and missing token must not throw out of the exclusive handler.
  await h.invoke(...pub, "compact", {});
  const cStatus = await h.invoke<SharedPublisherStatus>(...pub, "status");
  assert.equal(cStatus.pending?.pr, first.pending!.pr);

  // Execute with pending PR and missing token records Blocked via durable step instead of throwing.
  const rStatus = await h.invoke<SharedPublisherStatus>(...pub, "run", {});
  assert.equal(rStatus.stage, "blocked");
  assert.match(rStatus.error!, /ATLAS_GITHUB_TOKEN/);

  // Replaying an already-journaled check-pending-pr step does not construct atlasClient at all.
  h.stores.get(id)!.set("status", first);
  hooks.journal = new Map([
    [`${id}::check-pending-pr`, { ok: true, outcome: "open" }],
  ]);
  await h.invoke(...pub, "compact", {});
  delete hooks.journal;

  // Idle compact (no pending PR, no catalog) never constructs atlasClient either.
  h.stores.get(id)!.set("status", { ...first, pending: undefined });
  await h.invoke(...pub, "compact", {});
});

test("an uploaded CAR stays packed between builds, once the release has run for an hour", async (t) => {
  const p = await makePublisher(t);
  const big = (key: string) => key + "=" + "value".repeat(100_000);
  const cars = async () =>
    (await readdir(join(p.dir, "cars")))
      .filter((n) => !n.startsWith("."))
      .map((n) => n.replace(/\.[0-9a-f]{64}\.car\.zst$/, ".packed"));
  await p.seed("100", big("100"));
  const first = (await p.run()).pending!;

  // The node may still return to the release before this one.
  let uptime = 3599;
  t.mock.method(process, "uptime", () => uptime);
  await p.compact();
  assert.deepEqual(await cars(), [first.cid + ".car"]);
  uptime = 3600;
  const releases = join(p.root, "releases");
  await mkdir(releases);
  await writeFile(join(releases, "pending"), "0.1.999");
  process.env.MINING_RELEASES = releases;
  t.after(() => delete process.env.MINING_RELEASES);
  await p.compact();
  assert.deepEqual(await cars(), [first.cid + ".car"]);
  await rm(join(releases, "pending"));

  Object.assign(p.cfg, { garbageCollection: { packCars: false } });
  await p.compact();
  assert.deepEqual(await cars(), [first.cid + ".car"]);
  Reflect.deleteProperty(p.cfg, "garbageCollection");

  await p.compact();
  assert.deepEqual(await cars(), [first.cid + ".packed"]);
  assert.ok(!existsSync(join(p.dir, "out", "pinal-county.car")));

  // The merge is taken over without unpacking anything.
  p.atlas.setPrStatus(first.pr, "merged");
  const merged = await p.compact();
  assert.equal(merged.last?.cid, first.cid);
  assert.deepEqual(await cars(), [first.cid + ".packed"]);

  // A build reads its base as it is, also after one that died.
  await p.seed("200", big("200"));
  p.faults.crashAt = "hash+";
  assert.match((await p.run()).error!, /crash/);
  assert.deepEqual(await cars(), [first.cid + ".packed"]);
  delete p.faults.crashAt;

  const second = await p.run();
  assert.equal(second.stage, "published", second.error);
  assert.equal(await p.car(), big("100") + "," + big("200"));
  p.atlas.setPrStatus(second.pending!.pr, "merged");
  await p.compact();
  assert.deepEqual(await cars(), [second.pending!.cid + ".packed"]);
});

test("a packed base that elephant-cli refuses is unpacked and used", async (t) => {
  const p = await makePublisher(t);
  const big = (key: string) => key + "=" + "value".repeat(100_000);
  await p.seed("100", big("100"));
  const first = (await p.run()).pending!;
  t.mock.method(process, "uptime", () => 3600);
  await p.compact();
  const [packed] = (await readdir(join(p.dir, "cars"))).filter((n) =>
    n.endsWith(".car.zst"),
  );
  assert.ok(packed);

  let refused = 0;
  p.network.validate = async (args) => {
    const car = await readFile(args[1], "utf8");
    const root = "bagu" + sha256(car).slice(0, 16);
    const ok = root === cliFlag(args, "--expected-root");
    if (!ok) refused++;
    return {
      ok,
      report: { valid: true, root, data_groups: car.split(",").length },
    };
  };
  await p.seed("200", big("200"));
  const second = await p.run();
  assert.equal(refused, 1);
  assert.equal(second.stage, "published", second.error);
  assert.equal(await p.car(), big("100") + "," + big("200"));
  assert.ok((await carNames(p.dir)).includes(first.cid));
});

test("packing waits only if the release to go back to cannot read packed CARs", async (t) => {
  const releases = await tmpRoot(t, "releases-");
  process.env.MINING_RELEASES = releases;
  t.after(() => delete process.env.MINING_RELEASES);
  t.mock.method(process, "uptime", () => 60);
  /** The first start of 0.1.2, which the supervisor then accepts. */
  const packsAfterUpdate = async () => {
    await writeFile(join(releases, "current"), "0.1.1");
    await writeFile(join(releases, "pending"), "0.1.2");
    const p = await makePublisher(t);
    await p.seed("100", "100=" + "value".repeat(100_000));
    await p.run();
    const isPacked = async () => {
      await p.compact();
      const names = await readdir(join(p.dir, "cars"));
      return names.some((name) => name.endsWith(".car.zst"));
    };
    assert.equal(await isPacked(), false);
    await writeFile(join(releases, "current"), "0.1.2");
    await rm(join(releases, "pending"));
    return isPacked();
  };
  await mkdir(join(releases, "0.1.1/src"), { recursive: true });
  assert.equal(await packsAfterUpdate(), false);
  await writeFile(join(releases, "0.1.1/src/pack-car.ts"), "");
  assert.equal(await packsAfterUpdate(), true);
});

test("a CAR whose upload failed is not packed", async (t) => {
  const p = await makePublisher(t);
  await p.seed("100", "100=" + "value".repeat(100_000));
  p.network.offline = true;
  const failed = await p.run();
  assert.ok(failed.error);
  t.mock.method(process, "uptime", () => 9999);
  await p.compact();
  assert.deepEqual(await carNames(p.dir), [failed.lastBuild!.cid]);
});

/**
 * Starts a publish and holds it in `during`. Restate drops every connection of a
 * node that does not answer for a while, but the node still works on the calls.
 */
async function heldPublish(
  t: TestContext,
  during: "validate" | "upload",
  journal?: Map<string, unknown>,
) {
  const p = await makePublisher(t);
  assert.equal((await p.run()).stage, "empty");
  await p.seed("100", "100=one");
  const state = "SharedPublisher::04021~county";
  const before = p.h.stores.get(state)!;
  const connection = new AbortController();
  /** A repeat starts from the state that the first try began with. */
  const call = (id: string, input = {}, { signal } = new AbortController()) => {
    p.h.stores.set(state, structuredClone(before));
    return p.h.invoke<SharedPublisherStatus>(
      "SharedPublisher",
      "04021~county",
      "run",
      input,
      { id, attemptCompletedSignal: signal },
    );
  };
  const commands: string[] = [];
  const held = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  p.faults.before = async (command) => {
    commands.push(command);
    if (command !== during || commands.indexOf(during) < commands.length - 1)
      return;
    held.resolve();
    await release.promise;
  };
  /** Resolves at the next start or end of a step. */
  const step = (when: "beforeRun" | "afterRun", wanted: string) =>
    new Promise<void>((resolve) => {
      p.hooks[when] = (_service, _key, name) => {
        if (name === wanted) resolve();
      };
    });
  p.hooks.journal = journal;
  const first = call("first", {}, connection);
  await held.promise;
  return {
    ...p,
    call,
    commands,
    first,
    step,
    release: release.resolve,
    drop: () => connection.abort(),
  };
}

for (const [during, name] of [
  ["validate", "build-snapshot"],
  ["upload", "upload-artifacts"],
] as const)
  for (const finished of [false, true])
    test(`a call repeated after a connection lost during ${during} takes the ${finished ? "finished" : "running"} work over`, async (t) => {
      const p = await heldPublish(t, during, new Map());
      p.drop();
      if (finished) {
        const ended = p.step("afterRun", name);
        p.release();
        await ended;
      }
      const joined = p.step("beforeRun", name);
      const repeat = p.call("first");
      await joined;
      await setImmediate();
      // The upload is as young as before.
      if (!finished)
        assert.equal(await (await stageUpdate(t, p))(), during === "upload");
      p.release();
      const status = await repeat;
      assert.equal(status.stage, "published", status.error);
      assert.deepEqual(p.commands, [
        "hash",
        "validate",
        "export-tables",
        "upload",
        "upload",
      ]);
    });

test("a call that meets the work of a killed one tries again soon and counts no failure", async (t) => {
  const p = await heldPublish(t, "validate");
  p.drop();
  p.h.sent.length = 0;
  const met = await p.call("other");
  assert.equal(met.stage, "building");
  assert.match(met.error!, /Another publish is running/);
  assert.equal(met.retryAttempt, undefined);
  assert.equal(met.failingSince, undefined);
  const retry = p.h.sent.find((s) => s.method === "nudge")!;
  assert.equal(retry.delayMs, 60000);

  const ended = p.step("afterRun", "build-snapshot");
  p.release();
  await ended;
  p.h.advanceClock(60000);
  await p.h.invoke("SharedPublisher", "04021~county", "nudge", retry.input);
  assert.equal(p.uploads.length, 2);
});

test("a new schedule ends the wait for a busy lock, also after the county had two entries", async (t) => {
  const p = await heldPublish(t, "validate");
  p.drop();
  assert.equal((await p.call("other")).stage, "building");
  const nudge = async () => {
    await p.h.invoke("SharedPublisher", "04021~county", "nudge", {});
    return p.h.stores
      .get("SharedPublisher::04021~county")!
      .get("status") as Record<string, unknown>;
  };
  const { counties } = p.cfg;
  counties.twin = { ...counties.pinal, fips: "04021" };
  assert.equal((await nudge()).stage, "blocked");
  delete counties.twin;
  assert.equal((await nudge()).stage, "building");

  counties.pinal.publish!.schedule = { cron: "0 0 1 1 *", timeZone: "UTC" };
  p.h.advanceClock(60000);
  const held = await nudge();
  assert.equal(held.stage, "idle");
  for (const key of [
    "error",
    "errorPin",
    "retryAttempt",
    "nextRetryAt",
    "retrySchedule",
  ])
    assert.equal(held[key], undefined, key);
  const ended = p.step("afterRun", "build-snapshot");
  p.release();
  await ended;
});

test("a killed call does not upload the files of the call after it", async (t) => {
  const p = await heldPublish(t, "validate");
  const waiting = Promise.withResolvers<void>();
  const lane = Promise.withResolvers<void>();
  p.hooks.beforeRun = async (_service, _key, name) => {
    if (name !== "upload-artifacts") return;
    waiting.resolve();
    await lane.promise;
  };
  p.release();
  await waiting.promise;
  p.drop();
  const next = await p.call("other", { dryRun: true });
  assert.equal(next.stage, "dry-run", next.error);
  const ended = p.step("afterRun", "upload-artifacts");
  lane.resolve();
  await ended;
  assert.deepEqual(p.uploads, []);
});

for (const during of ["validate", "upload"] as const)
  test(`a node that stops during ${during} starts no further command and records no failure`, async (t) => {
    const p = await heldPublish(t, during);
    const started = [...p.commands];
    p.runtime.stop();
    p.release();
    await assert.rejects(p.first, /aborted/);
    assert.deepEqual(p.commands, started);
  });

test("a killed call does not take back the proposal of the call after it", async (t) => {
  const p = await makePublisher(t);
  await p.seed("100", "100=one");
  const first = (await p.run()).pending!;
  p.atlas.setPrStatus(first.pr, "closed");
  const state = "SharedPublisher::04021~county";
  const before = structuredClone(p.h.stores.get(state)!);
  const connection = new AbortController();
  const asked = Promise.withResolvers<void>();
  const answer = Promise.withResolvers<void>();
  const status = p.atlas.atlas.status!;
  p.atlas.atlas.status = async (repo, url) => {
    p.atlas.atlas.status = status;
    asked.resolve();
    await answer.promise;
    return status(repo, url);
  };
  void p.h.invoke(
    "SharedPublisher",
    "04021~county",
    "run",
    {},
    {
      id: "killed",
      attemptCompletedSignal: connection.signal,
    },
  );
  await asked.promise;
  connection.abort();
  p.h.stores.set(state, before);
  const next = await p.run();
  assert.equal(next.stage, "published", next.error);
  const ended = new Promise<void>((resolve) => {
    p.hooks.afterRun = (_service, _key, name) => {
      if (name === "check-pending-pr") resolve();
    };
  });
  // The first pull request was closed, whatever became of the next one.
  p.atlas.setPrStatus(first.pr, "closed");
  answer.resolve();
  await ended;
  const again = await p.run();
  assert.equal(again.stage, "unchanged", again.error);
  assert.equal(again.pending?.pr, next.pending!.pr);
});
