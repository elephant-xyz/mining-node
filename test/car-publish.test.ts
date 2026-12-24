import { DatabaseSync } from "node:sqlite";
import assert from "node:assert/strict";
import {
  mkdir,
  readFile,
  readdir,
  rm,
  stat,
  writeFile,
} from "node:fs/promises";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { cacheCandidate, requireBaseline } from "../src/car-cache.ts";
import { isSharedInputCounty, readConfig } from "../src/config.ts";
import { planCounty } from "../src/county-plan.ts";
import { buildGroupCar } from "../src/cli-publish.ts";
import AdmZip from "adm-zip";
import type { SharedPublisherStatus } from "../src/shared-publisher.ts";
import { elephantCli, type Cli } from "../src/mortgage-publish.ts";
import {
  cliFlag,
  COMMIT_A,
  COMMIT_B,
  writeOwner,
  fakeAtlas,
  setupSharedNode,
  pinalCountyCfg,
  seedValidatedOutput,
  sha256,
  fakePublishCli,
  pinalPlanReport,
  tmpRoot,
} from "./shared-input-harness.ts";

test("CLI hash receives the confirmed root and composite key and emits only the merged CAR", async (t) => {
  const root = await tmpRoot(t, "car-build-");
  const outDir = join(root, "out"),
    groupDir = join(root, "group");
  await mkdir(groupDir);
  await mkdir(outDir);
  const path = join(root, "base.car");
  await writeFile(path, "100");
  await writeFile(join(groupDir, "change.zip"), "200");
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
        base + "," + (await readFile(join(args[1], "change.zip"), "utf8")),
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
  const build = () =>
    buildGroupCar({
      outDir,
      groupDir,
      cli,
      page: null,
      state: "AZ",
      county: "pinal",
      fips: "04021",
      groupKey: "county",
      incremental: {
        identity: ["parcel_identifier", "year"],
        base: { path, cid: "expected" },
      },
    });
  const built = await build();
  assert.equal(await readFile(built.car, "utf8"), "100,200");
  assert.equal(built.records, 2);
  reportedBase = "wrong";
  await assert.rejects(build(), /hash report/);
});

async function makePublisher(t: TestContext, ranked = false) {
  const root = await tmpRoot(t, "base-pub-");
  const dir = join(root, "publish-shared", "04021", "county");
  const list = join(root, "list.csv");
  await writeFile(list, "parcel_id\n100\n");
  const report = {
    ...pinalPlanReport(),
    publication_identities: { County: ["parcel_identifier"] } as
      | { County: string[] }
      | undefined,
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
  const client: Cli = async (args, _timeout, env) => {
    if (args[0] === "hash" && args.includes("--identity-field")) {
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
      const changes = await Promise.all(
        (await readdir(args[1])).map((f) => readFile(join(args[1], f), "utf8")),
      );
      inputs.push(changes);
      const records = new Map<string, string>();
      if (args.includes("--base-car")) {
        const base = await readFile(cliFlag(args, "--base-car"), "utf8");
        assert.equal(
          "bagu" + sha256(base).slice(0, 16),
          cliFlag(args, "--base-cid"),
        );
        for (const s of base.split(",")) records.set(s.split("=")[0], s);
      }
      const prior = records.size;
      for (const s of changes) records.set(s.split("=")[0], s);
      const added = records.size - prior;
      const updated = changes.length - added;
      await writeFile(
        cliFlag(args, "--output-car"),
        [...records.values()].sort().join(","),
      );
      return {
        ok: true,
        report: {
          identity_fields: ["parcel_identifier"],
          base_cid: args.includes("--base-cid")
            ? cliFlag(args, "--base-cid")
            : null,
          car: {
            root:
              "bagu" +
              sha256([...records.values()].sort().join(",")).slice(0, 16),
          },
          records: {
            total: records.size,
            added,
            updated,
            unchanged: 0,
            preserved: prior - updated,
          },
        },
      };
    }
    if (args[0] === "validate") {
      validations.push(args[1]);
      if (network.validate && args.some((x) => x.includes(".validate-")))
        return network.validate(args);
      const car = await readFile(args[1], "utf8");
      const root = "bagu" + sha256(car).slice(0, 16);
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
  const { cfg, h, runtime, ownerFile } = await setupSharedNode(
    root,
    "pinal",
    pinalCountyCfg(list),
    client,
    undefined,
    atlas.atlas,
  );
  t.after(() => runtime.close());
  const repin = async (commit: string, fields?: string[]) => {
    await h.invoke("HarvestFleet", "studio", "sourceDone", {
      name: "pinal",
      sourceId: "assessor",
      again: false,
    });
    report.config_commit = commit;
    report.publication_identities = fields ? { County: fields } : undefined;
    const generation = ++cfg.counties.pinal.generation;
    await writeOwner(ownerFile, "studio", generation);
    await h.invoke("HarvestFleet", "studio", "reconcile");
  };
  await h.invoke("HarvestFleet", "studio", "reconcile");
  const run = () =>
    h.invoke<SharedPublisherStatus>(
      "SharedPublisher",
      "04021~county",
      "run",
      {},
    );
  const seed = async (recordKey: string, payload: string, redoRun?: number) => {
    const { archive } = await seedValidatedOutput({
      root,
      recordKey,
      payload,
      runId: payload,
      redoRun,
      configCommit: report.config_commit,
      generation: cfg.counties.pinal.generation,
    });
    return join(root, archive.location);
  };
  return {
    root,
    cfg,
    dir,
    atlas,
    seed,
    run,
    inputs,
    network,
    uploads,
    repin,
    validations,
  };
}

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
  assert.ok((await stat(stored)).isFile());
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

test("a larger retry frees the failed CAR and covers old and new records", async (t) => {
  const { seed, run, atlas, dir, network } = await makePublisher(t);
  const path = (cid: string) => join(dir, "cars", cid + ".car");
  await seed("100", "100=one");
  const first = (await run()).pending!;
  atlas.setPrStatus(first.pr, "merged");
  await seed("200", "200=two");
  network.offline = true;
  const failed = await run();
  assert.equal(failed.stage, "failed");
  const built = path(failed.lastBuild!.cid);
  network.offline = false;
  await seed("300", "300=three");
  const next = (await run()).pending!;
  await assert.rejects(stat(built), { code: "ENOENT" });
  assert.equal(
    await readFile(path(next.cid), "utf8"),
    "100=one,200=two,300=three",
  );
  assert.ok((await stat(path(first.cid))).isFile());
  atlas.setPrStatus(next.pr, "merged");
  assert.equal((await run()).stage, "unchanged");
  await assert.rejects(stat(built), { code: "ENOENT" });
  await assert.rejects(stat(path(first.cid)), { code: "ENOENT" });
  assert.ok((await stat(path(next.cid))).isFile());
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
  const { seed, run, dir, network } = await makePublisher(t);
  await seed("100", "100=one");
  const first = (await run()).pending!;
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

test("closing a PR keeps its inputs, merging reclaims only the confirmed ZIPs", async (t) => {
  const { seed, run, atlas } = await makePublisher(t);
  const one = await seed("100", "100=old", 2);
  const first = await run();
  atlas.setPrStatus(first.pending!.pr, "closed");
  const retry = await run();
  assert.equal(retry.stage, "published", retry.error);
  assert.ok((await stat(one)).isFile());
  atlas.setPrStatus(retry.pending!.pr, "merged");
  const two = await seed("200", "200=new");
  const result = await run();
  assert.equal(result.stage, "published", result.error);
  await assert.rejects(stat(one), { code: "ENOENT" });
  assert.ok((await stat(two)).isFile());
});

test("an adopted legacy record is included once and retained until its CAR is confirmed", async (t) => {
  const { root, seed, run, atlas, inputs, dir } = await makePublisher(t);
  const legacy = join(root, "publish-runs", "pinal", "county", "validated");
  await mkdir(legacy, { recursive: true });
  const name = "run-0001.zip";
  await writeFile(join(legacy, name), "100=original");
  const first = await run();
  assert.equal(first.stage, "published", first.error);
  assert.equal(
    await readFile(join(dir, "legacy-validated", name), "utf8"),
    "100=original",
  );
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
  for (const path of ["group", "out/tables", "out/hashed"])
    await assert.rejects(stat(join(dir, path)), { code: "ENOENT" });
});

test("publication defers a build before materialization when the reserved free space would be exhausted", async (t) => {
  const { cfg, seed, run, inputs, uploads } = await makePublisher(t);
  Object.assign(cfg, {
    garbageCollection: {
      enabled: true,
      dryRun: false,
      retention: { previousCarDays: 0 },
      diskPressure: { enabled: true, criticalWatermarkGB: 999999 },
    },
  });
  await seed("100", "100=one");
  const s = await run();
  assert.equal(s.stage, "failed");
  assert.match(s.error!, /insufficient.*space/i);
  assert.ok(s.nextRetryAt);
  assert.equal(inputs.length, 0);
  assert.equal(uploads.length, 0);
});

test("non-incremental shared publication budgets 2x input bytes on same-FS without hashed ZIPs", async (t) => {
  const { cfg, seed, run, repin } = await makePublisher(t);
  await repin(COMMIT_B);
  const reserveGB = 100000;
  Object.assign(cfg, {
    garbageCollection: {
      enabled: true,
      dryRun: false,
      diskPressure: { enabled: true, criticalWatermarkGB: reserveGB },
    },
  });
  const payload = "x".repeat(100);
  await seed("100", payload);
  const s = await run();
  assert.equal(s.stage, "failed");
  const expectedNeeded = reserveGB * 1e9 + Buffer.byteLength(payload) * 2;
  assert.match(
    s.error!,
    new RegExp(`need ${expectedNeeded} bytes including reserve`),
  );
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
      base?: { path: string; cid: string },
    ) => {
      const groupDir = join(root, pass, "group");
      const outDir = join(root, pass, "out");
      await mkdir(groupDir, { recursive: true });
      await mkdir(outDir);
      const dir = join(fixtures!, "validate", "clean");
      for (const [id, company] of Object.entries(records)) {
        const zip = new AdmZip();
        for (const name of await readdir(dir)) {
          const text = (await readFile(join(dir, name), "utf8"))
            .replaceAll("12345", id)
            .replaceAll("Acme Property Management LLC", company);
          zip.addFile(name, Buffer.from(text));
        }
        zip.writeZip(join(groupDir, id + ".zip"));
      }
      return buildGroupCar({
        cli,
        groupDir,
        outDir,
        state: "AZ",
        county: "pinal",
        fips: "04021",
        groupKey: "property_management",
        page: null,
        incremental: { identity, base },
      });
    };
    const first = await run("first", { "12345": "A LLC", "12346": "B LLC" });
    const cid = first.entry.cid;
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
    const base = { path, cid };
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
    });
    const full = await run("clean", {
      "12345": "C LLC",
      "12346": "B LLC",
      "12347": "D LLC",
    });
    assert.equal(changed.entry.cid, full.entry.cid);
    assert.equal(changed.entry.tables, full.entry.tables);
    await assert.rejects(
      run("wrong", { "12345": "E LLC" }, { ...base, cid: changed.entry.cid }),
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
  assert.ok((await stat(join(dir, "group"))).isDirectory());
  Reflect.deleteProperty(cfg, "garbageCollection");
  assert.equal((await run()).stage, "unchanged");
  await assert.rejects(stat(stored), { code: "ENOENT" });
});

test("a replacement staged before reconciliation cannot strand the prior published ZIP", async (t) => {
  const { seed, run, atlas } = await makePublisher(t);
  const previous = await seed("same", "100=before");
  const first = await run();
  atlas.setPrStatus(first.pending!.pr, "merged");
  const updated = await seed("same", "100=after");
  const latest = await run();
  assert.equal(latest.stage, "published", latest.error);
  await assert.rejects(stat(previous), { code: "ENOENT" });
  assert.equal(await readFile(updated, "utf8"), "100=after");
});

test("an invalid published ZIP cannot be silently deleted during baseline promotion", async (t) => {
  const { seed, run, atlas } = await makePublisher(t);
  const stored = await seed("100", "100=old");
  const first = await run();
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
  const { seed, run, atlas, dir } = await makePublisher(t);
  const original = await seed("100", "100=one");
  const first = await run();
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
