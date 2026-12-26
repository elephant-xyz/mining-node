import { test } from "node:test";
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { createHash } from "node:crypto";
import {
  mkdir,
  mkdtemp,
  readFile,
  readdir,
  rm,
  stat,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as wait } from "node:timers/promises";
import { promisify } from "node:util";
import { readConfig } from "../src/config.ts";
import { builtIn } from "../src/prepare-cli.ts";
import { paths, publishSnapshot } from "../src/publish-run.ts";
import {
  cleanupMerged,
  preparedZips,
  recordDays,
  type PublishOptions,
  transformPrepared,
  publishValidated,
  uploadedRecords,
} from "../src/cli-publish.ts";
import { services } from "../src/services.ts";
import { createUploadLanes } from "../src/upload-lanes.ts";
import {
  NO_ROOM,
  noRoom,
  createRuntimeHarness,
  HOURLY_LIVE,
  stageUpdate,
  listedZips,
  type ServiceDef,
} from "./shared-input-harness.ts";
import {
  Blocked,
  uploadGroupArtifacts,
  githubAtlas,
  elephantCli,
  type AtlasClient,
  type Cli,
  type CountyPage,
} from "../src/mortgage-publish.ts";

// Convenience for running both stages manually.
async function publishPrepared(o: PublishOptions & { script: string[] }) {
  const { failed } = await transformPrepared(o);
  const published = await publishValidated(o);
  return { ...published, failed };
}

// A stand-in for elephant-cli that writes real files: transform copies its
// input, hash lists the ZIPs it was given in the CAR, export-tables derives
// the group CID from that list.
function fakeCli(fail: Record<string, string> = {}, group = "permit") {
  const calls: string[][] = [];
  const cli: Cli = async (args) => {
    calls.push(args);
    const at = (flag: string) => args[args.indexOf(flag) + 1];
    switch (args[0]) {
      case "transform": {
        const input = at("--input-zip");
        if (fail[input] === "transform")
          return { ok: false, report: { error: "no mortgage found" } };
        await writeFile(at("--output-zip"), await readFile(input));
        return { ok: true, report: {} };
      }
      case "validate":
        if (
          !args[1].endsWith(".car") &&
          Object.entries(fail).some(
            ([zip, step]) =>
              step === "validate" &&
              args[1].endsWith("-" + zip.split("/").pop()),
          )
        )
          return { ok: false, report: { error: "missing lender" } };
        return { ok: true, report: {} };
      case "hash": {
        const names = [];
        for (const [name, path] of await listedZips(args)) {
          assert.ok(await exists(path));
          names.push(name);
        }
        await writeFile(at("--output-car"), names.join("\n"));
        return { ok: true, report: { files: names.length } };
      }
      case "export-tables": {
        const car = await readFile(args[1], "utf8");
        const cid =
          "bafy" + createHash("sha256").update(car).digest("hex").slice(0, 12);
        const page: CountyPage = JSON.parse(
          await readFile(at("--atlas-page"), "utf8").catch(
            () => '{"county":"duval","state":"FL","fips":"12031","groups":{}}',
          ),
        );
        page.groups[group] = {
          cid,
          tables: "bafytables",
          schema: "bafyschema",
        };
        await writeFile(at("--atlas-page"), JSON.stringify(page));
        return { ok: true, report: {} };
      }
      case "upload":
        return { ok: true, report: {} };
    }
    throw Error("unexpected " + args[0]);
  };
  return { cli, calls };
}

function fakeAtlas(page: CountyPage | null = null) {
  const proposals: Parameters<NonNullable<AtlasClient["propose"]>>[0][] = [];
  let status: "merged" | "open" | "closed" = "open";
  const atlas: AtlasClient = {
    page: async () => page,
    async propose(p) {
      proposals.push(p);
      return "https://github.com/elephant-xyz/atlas/pull/" + proposals.length;
    },
    status: async () => status,
  };
  return { atlas, proposals, set: (s: typeof status) => (status = s) };
}

async function setup() {
  const root = await mkdtemp(join(tmpdir(), "publish-runs-"));
  const prepareRoot = join(root, "prepare", "duval", "permit");
  const work = join(root, "work");
  const addRun = async (run: string, n: number, active = false) => {
    await mkdir(join(prepareRoot, run, "prepared"), { recursive: true });
    for (let i = 1; i <= n; i++)
      await writeFile(
        join(prepareRoot, run, "prepared", String(i).padStart(4, "0") + ".zip"),
        `${run}/${i}`,
      );
    if (!active) await writeFile(join(prepareRoot, run, "run.json"), "{}");
  };
  return { root, prepareRoot, work, addRun };
}

const base = {
  county: "duval",
  state: "FL",
  fips: "12031",
  dataGroup: "Permit",
  script: ["--transform-zip", "/tmp/permit-transform.zip"],
  transform: "cccccccccccc",
  cliVersion: "2.5.0",
  repo: "elephant-xyz/atlas",
  dryRun: false,
};
const exists = (path: string) =>
  stat(path).then(
    () => true,
    () => false,
  );

test("separate mining entries publish their groups to one configured county", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "county-groups-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const page: CountyPage = {
    county: "sacramento",
    state: "CA",
    fips: "06067",
    groups: {},
  };
  const a = fakeAtlas(page);
  const entry = (dataGroup: string, county?: string) => ({
    owner: "studio",
    state: "CA",
    site: "records",
    hosts: ["records.example"],
    dataGroup,
    prepare: { source: "records.example", county },
    publish: { enabled: true, dryRun: false },
  });
  const { counties } = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root },
      counties: {
        "sacramento-tax": entry("Tax"),
        "parcel-sales": entry("Sales History", "Sacramento"),
        "sacramento-property-improvement": entry("Property Improvement"),
      },
    }),
  );
  const path = "counties/CA/sacramento.json";
  for (const [county, source] of Object.entries(counties)) {
    const c = { ...source, county };
    assert.ok(c.dataGroup);
    const group = c.dataGroup.toLowerCase().replaceAll(" ", "_");
    assert.equal(builtIn(c)?.[3].toLowerCase(), "sacramento");
    const { work } = paths(root, c);
    assert.equal(work, join(root, "publish-runs", county, group));
    await mkdir(join(work, "validated"), { recursive: true });
    await writeFile(join(work, "validated", "run-1.zip"), county);
    const { cli, calls } = fakeCli({}, group);
    await publishSnapshot(
      root,
      c,
      async () => ({ cli, version: "test" }),
      async () => {},
      {
        ...a.atlas,
        page: async (_, lookup) => {
          assert.equal(lookup, path);
          return page;
        },
      },
    );
    const args = calls.find(([command]) => command === "export-tables")!;
    assert.equal(args[args.indexOf("--county") + 1], "sacramento");
    assert.equal(args[args.indexOf("--fips") + 1], "06067");
    assert.equal(
      args[args.indexOf("--atlas-page") + 1],
      join(work, "out", "atlas", path),
    );
    const proposal = a.proposals.at(-1)!;
    assert.equal(proposal.path, path);
    assert.equal(proposal.branch, `mining-node/${group}-ca-sacramento`);
    assert.ok(JSON.parse(proposal.content).groups[group]);
  }
});

test("every prepared ZIP is transformed, validated, hashed into one CAR, uploaded and proposed", async () => {
  const s = await setup();
  await s.addRun("2026-12-01_2026-12-01-a", 2);
  await s.addRun("2026-12-02_2026-12-02-b", 1);
  const { cli, calls } = fakeCli();
  const a = fakeAtlas();
  const result = await publishPrepared({ ...base, ...s, cli, atlas: a.atlas });
  assert.equal(result.outcome, "published");
  assert.equal(result.records, 3);
  const transforms = calls.filter((c) => c[0] === "transform");
  assert.equal(transforms.length, 3);
  for (const t of transforms) {
    assert.equal(t[t.indexOf("--data-group") + 1], "Permit");
    assert.equal(
      t[t.indexOf("--transform-zip") + 1],
      "/tmp/permit-transform.zip",
    );
    assert.ok(t.includes("--embed-captures"));
  }
  assert.deepEqual(
    calls.map((c) => c[0]),
    [
      ...Array(3).fill(["transform", "validate"]).flat(),
      "hash",
      "validate",
      "export-tables",
      "upload",
      "upload",
    ],
  );
  assert.equal(a.proposals.length, 1);
  const p = a.proposals[0];
  assert.equal(p.branch, "mining-node/permit-fl-duval");
  assert.equal(p.path, "counties/FL/duval.json");
  assert.match(p.title, /^FL\/duval: permit group, 3 records$/);
  assert.equal(JSON.parse(p.content).groups.permit.cid, result.cid);
  const state = JSON.parse(await readFile(join(s.work, "state.json"), "utf8"));
  assert.equal(state.pending.pr, result.pr);
  assert.equal(state.pending.names.length, 3);
});

test("single-group publishers take turns to upload and build in the meantime", async (t) => {
  const { root } = await setup();
  t.after(() => rm(root, { recursive: true, force: true }));
  const names = ["duval", "orange", "polk"];
  const cfg = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root },
      // One build at a time: an upload that keeps its place would show.
      publishConcurrency: 1,
      counties: Object.fromEntries(
        names.map((name) => [
          name,
          {
            enabled: true,
            owner: "studio",
            state: "FL",
            site: name,
            hosts: ["records.example"],
            dataGroup: "Permit",
            prepare: { source: "records.example" },
            recent: { timeZone: "America/New_York" },
            publish: HOURLY_LIVE,
          },
        ]),
      ),
    }),
  );
  const fake = fakeCli();
  let building = 0;
  let mostBuilding = 0;
  let built = 0;
  const uploads: (() => void)[] = [];
  const cli: Cli = async (args) => {
    if (args[0] === "hash") mostBuilding = Math.max(mostBuilding, ++building);
    if (args[0] === "upload" && args[1].endsWith(".car"))
      await new Promise<void>((resolve) => uploads.push(resolve));
    await wait(5);
    const result = await fake.cli(args);
    if (args[0] === "export-tables") {
      building--;
      built++;
    }
    return result;
  };
  const runtime = services(cfg, "http://127.0.0.1:18080", async () => cfg, {
    root,
    resolve: async () => ({ cli, version: "test" }),
    atlas: fakeAtlas().atlas,
  });
  t.after(() => runtime.close());
  const h = createRuntimeHarness(
    runtime.definitions as unknown as ServiceDef[],
  );
  const publish = (name: string) =>
    h.invoke("MiningWorker", name + "-publish", "advance", {
      c: { ...cfg.counties[name], county: name },
      stage: "publish",
    });
  for (const name of names) {
    const { work } = paths(root, { ...cfg.counties[name], county: name });
    await mkdir(join(work, "validated"), { recursive: true });
    await writeFile(join(work, "validated", "r1-0001.zip"), name);
    // The first call only starts the schedule.
    await publish(name);
  }
  h.advanceClock(2 * 3_600_000);
  const runs = Promise.all(names.map(publish));
  const soon = { interval: 10, timeout: 3000 };
  await t.waitFor(
    () => assert.equal(built, 3, "an upload kept a build waiting"),
    soon,
  );
  assert.equal(mostBuilding, 1);
  for (let done = 1; done <= 3; done++) {
    await t.waitFor(() => assert.equal(uploads.length, done), soon);
    await wait(30);
    assert.equal(uploads.length, done);
    // The file of an upload that is cut would have to be built again.
    if (done === 3)
      assert.equal(await (await stageUpdate(t, { root, h }))(), false);
    uploads[done - 1]();
  }
  await runs;
  for (const name of names) {
    const status = await h.invoke<{ published?: number; error?: string }>(
      "MiningWorker",
      name + "-publish",
      "status",
    );
    assert.equal(status.error, undefined);
    assert.equal(status.published, 1);
  }
});

test("a publisher whose attempt ends leaves the upload queue at once", async (t) => {
  const s = await setup();
  t.after(() => rm(s.root, { recursive: true, force: true }));
  await s.addRun("r1", 1);
  const { run } = createUploadLanes();
  const car = join(s.root, "other.car");
  await writeFile(car, "");
  const other = Promise.withResolvers<void>();
  const uploading = run(car, () => other.promise);
  const { cli, calls } = fakeCli();
  const attempt = new AbortController();
  const queued = publishPrepared({
    ...base,
    ...s,
    cli,
    atlas: fakeAtlas().atlas,
    signal: attempt.signal,
    limitUpload: (...args) => {
      setTimeout(() => attempt.abort(), 20);
      return run(...args);
    },
  });
  await assert.rejects(queued, { name: "AbortError" });
  assert.ok(!calls.some(([command]) => command === "upload"));
  // The place it left goes to the next one.
  other.resolve();
  await uploading;
  assert.equal(await run(car, async () => "next"), "next");
});

test("a record that fails transform or validation is left out, the rest publish", async () => {
  const s = await setup();
  await s.addRun("r1", 3);
  const zips = await preparedZips(s.prepareRoot);
  const { cli } = fakeCli({ [zips[0]]: "transform", [zips[2]]: "validate" });
  const result = await publishPrepared({
    ...base,
    ...s,
    cli,
    atlas: fakeAtlas().atlas,
  });
  assert.equal(result.records, 1);
  assert.deepEqual(
    result.failed.map((f) => [f.zip, f.error.split(":")[0]]),
    [
      [zips[0], "transform"],
      [zips[2], "validate"],
    ],
  );
  assert.equal(
    await readFile(join(s.work, "out", "duval-permit.car"), "utf8"),
    "r1-0002.zip",
  );
});

test("a dry run builds and checks but uploads nothing and opens no pull request", async () => {
  const s = await setup();
  await s.addRun("r1", 1);
  const { cli, calls } = fakeCli();
  const a = fakeAtlas();
  const result = await publishPrepared({
    ...base,
    ...s,
    cli,
    atlas: a.atlas,
    dryRun: true,
  });
  assert.equal(result.outcome, "dry-run");
  assert.equal(await uploadedRecords(s.work), 0);
  assert.ok(!calls.some((c) => c[0] === "upload"));
  assert.equal(a.proposals.length, 0);
  assert.match(await readFile(join(s.work, "out", "pr.md"), "utf8"), /Dry run/);
});

test("nothing prepared, nothing published", async () => {
  const s = await setup();
  const { cli, calls } = fakeCli();
  const result = await publishPrepared({
    ...base,
    ...s,
    cli,
    atlas: fakeAtlas().atlas,
  });
  assert.equal(result.outcome, "empty");
  assert.equal(calls.length, 0);
});

test("ZIPs are deleted only once the pull request is merged, and their records stay in later CARs", async () => {
  const s = await setup();
  await s.addRun("r1", 2);
  const { cli, calls } = fakeCli();
  const a = fakeAtlas();
  await publishPrepared({ ...base, ...s, cli, atlas: a.atlas });

  // Still open: nothing is deleted.
  assert.equal(
    (await cleanupMerged({ ...s, repo: base.repo, atlas: a.atlas })).outcome,
    "open",
  );
  assert.equal((await preparedZips(s.prepareRoot)).length, 2);

  // A run that starts after the proposal is never touched by its cleanup.
  await s.addRun("r2", 1);
  a.set("merged");
  const cleaned = await cleanupMerged({
    ...s,
    repo: base.repo,
    atlas: a.atlas,
  });
  assert.deepEqual(cleaned, {
    outcome: "deleted",
    pr: "https://github.com/elephant-xyz/atlas/pull/1",
    deleted: 2,
  });
  assert.equal(await exists(join(s.prepareRoot, "r1")), false);
  assert.deepEqual(await preparedZips(s.prepareRoot), [
    join(s.prepareRoot, "r2", "prepared", "0001.zip"),
  ]);

  // The next publish transforms only the new ZIP but hashes all three records.
  calls.length = 0;
  a.set("open");
  const next = await publishPrepared({ ...base, ...s, cli, atlas: a.atlas });
  assert.equal(calls.filter((c) => c[0] === "transform").length, 1);
  assert.equal(next.records, 3);
  assert.equal(
    await readFile(join(s.work, "out", "duval-permit.car"), "utf8"),
    "r1-0001.zip\nr1-0002.zip\nr2-0001.zip",
  );
  assert.match(a.proposals[1].title, /3 records/);
});

test("a ZIP that failed is kept after the merge, and published once it works", async () => {
  const s = await setup();
  await s.addRun("r1", 2);
  await s.addRun("r2", 1);
  const [good, failed, alsoFailed] = await preparedZips(s.prepareRoot);
  const a = fakeAtlas();
  const { cli } = fakeCli({ [failed]: "transform", [alsoFailed]: "transform" });
  await publishPrepared({ ...base, ...s, cli, atlas: a.atlas });
  a.set("merged");
  const cleaned = await cleanupMerged({
    ...s,
    repo: base.repo,
    atlas: a.atlas,
  });
  assert.equal(cleaned.outcome === "deleted" && cleaned.deleted, 1);
  assert.equal(await exists(good), false);
  assert.deepEqual(await preparedZips(s.prepareRoot), [failed, alsoFailed]);

  // Say the transform was fixed: both are still there to publish.
  const next = await publishPrepared({
    ...base,
    ...s,
    cli: fakeCli().cli,
    atlas: a.atlas,
  });
  assert.equal(next.records, 3);
  await cleanupMerged({ ...s, repo: base.repo, atlas: a.atlas });
  assert.deepEqual(await preparedZips(s.prepareRoot), []);
});

test("a pull request closed without merging deletes nothing; the next publish proposes again", async () => {
  const s = await setup();
  await s.addRun("r1", 1);
  const { cli } = fakeCli();
  const a = fakeAtlas();
  await publishPrepared({ ...base, ...s, cli, atlas: a.atlas });
  // A proposal from before upload counts were stored.
  const path = join(s.work, "state.json");
  const prior = JSON.parse(await readFile(path, "utf8"));
  delete prior.uploaded;
  await writeFile(path, JSON.stringify(prior));
  assert.equal(await uploadedRecords(s.work), 1);
  a.set("closed");
  assert.equal(
    (await cleanupMerged({ ...s, repo: base.repo, atlas: a.atlas })).outcome,
    "closed",
  );
  assert.equal((await preparedZips(s.prepareRoot)).length, 1);
  assert.equal(await uploadedRecords(s.work), 1);
  const again = await publishPrepared({ ...base, ...s, cli, atlas: a.atlas });
  assert.equal(again.outcome, "published");
  assert.equal(a.proposals.length, 2);
});

test("an unchanged group is not uploaded or proposed twice", async () => {
  const s = await setup();
  await s.addRun("r1", 1);
  const { cli, calls } = fakeCli();
  const a = fakeAtlas();
  await publishPrepared({ ...base, ...s, cli, atlas: a.atlas });
  calls.length = 0;
  const again = await publishPrepared({ ...base, ...s, cli, atlas: a.atlas });
  assert.equal(again.outcome, "unchanged");
  assert.deepEqual(calls, []);
  assert.equal(a.proposals.length, 1);
});

test("a group on Atlas this node did not publish blocks the publish unless replacing is allowed", async () => {
  const s = await setup();
  await s.addRun("r1", 1);
  const page: CountyPage = {
    county: "duval",
    state: "FL",
    fips: "12031",
    groups: { permit: { cid: "bafyforeign", tables: "t", schema: "s" } },
  };
  const { cli } = fakeCli();
  await assert.rejects(
    publishPrepared({ ...base, ...s, cli, atlas: fakeAtlas(page).atlas }),
    Blocked,
  );
  const a = fakeAtlas(page);
  const ok = await publishPrepared({
    ...base,
    ...s,
    cli,
    atlas: a.atlas,
    allowReplace: true,
  });
  assert.equal(ok.outcome, "published");
  assert.match(a.proposals[0].body, /replaces \| `bafyforeign`/);
});

test("GitHub reports merged, open or closed for this repository's pull requests only", async () => {
  const answers: Record<string, object> = {
    "/repos/elephant-xyz/atlas/pulls/7": { merged: true, state: "closed" },
    "/repos/elephant-xyz/atlas/pulls/8": { merged: false, state: "open" },
    "/repos/elephant-xyz/atlas/pulls/9": { merged: false, state: "closed" },
  };
  const send = (async (url: string) => {
    const body = answers[new URL(url).pathname];
    return new Response(JSON.stringify(body ?? {}), {
      status: body ? 200 : 404,
    });
  }) as unknown as typeof fetch;
  const gh = githubAtlas("token", send);
  const pr = (n: number) => "https://github.com/elephant-xyz/atlas/pull/" + n;
  assert.equal(await gh.status!("elephant-xyz/atlas", pr(7)), "merged");
  assert.equal(await gh.status!("elephant-xyz/atlas", pr(8)), "open");
  assert.equal(await gh.status!("elephant-xyz/atlas", pr(9)), "closed");
  await assert.rejects(
    gh.status!("elephant-xyz/atlas", "https://github.com/other/repo/pull/7"),
    /Not a pull request/,
  );
});

test("a fresh Atlas page comes from the GitHub API, not from the cached copy", async () => {
  const send = (async (url: string) =>
    new URL(url).host === "api.github.com"
      ? Response.json({
          content: Buffer.from('{"groups":{"tax":{"cid":"new"}}}').toString(
            "base64",
          ),
        })
      : Response.json({
          groups: { tax: { cid: "old" } },
        })) as unknown as typeof fetch;
  const { page } = githubAtlas("token", send);
  const cid = async (fresh?: boolean) =>
    (await page("o/atlas", "counties/FL/lake.json", fresh))?.groups.tax.cid;
  assert.equal(await cid(), "old");
  assert.equal(await cid(true), "new");
});

test("an open proposal keeps its validated records through later attempts and the next merge", async () => {
  const s = await setup();
  await s.addRun("r1", 1);
  const [zip] = await preparedZips(s.prepareRoot);
  const a = fakeAtlas();
  const options = { ...base, ...s, atlas: a.atlas };
  await publishPrepared({ ...options, cli: fakeCli().cli });
  const { cli, calls } = fakeCli({ [zip]: "transform" });
  assert.equal(
    (await publishPrepared({ ...options, cli })).outcome,
    "unchanged",
  );
  assert.ok(!calls.some(([command]) => command === "transform"));
  a.set("merged");
  await cleanupMerged(options);
  await s.addRun("r2", 1);
  assert.equal((await publishPrepared({ ...options, cli })).records, 2);
});

test("publication consumes only records validated before the hourly snapshot", async () => {
  const s = await setup();
  await s.addRun("r1", 1);
  const { cli, calls } = fakeCli();
  const a = fakeAtlas();
  const options = { ...base, ...s, cli, atlas: a.atlas };
  assert.equal((await publishValidated(options)).outcome, "empty");
  assert.deepEqual(await transformPrepared(options), {
    prepared: 1,
    validated: 1,
    failed: [],
    more: false,
  });
  assert.deepEqual(
    calls.map(([command]) => command),
    ["transform", "validate"],
  );
  await s.addRun("r2", 1);
  const first = await publishValidated({
    ...options,
    cli: async (args) => {
      if (args[0] === "hash") await transformPrepared(options);
      return cli(args);
    },
  });
  assert.equal(first.records, 1);
  a.set("merged");
  await cleanupMerged(options);
  assert.equal((await preparedZips(s.prepareRoot)).length, 1);
  assert.deepEqual(await transformPrepared(options), {
    prepared: 2,
    validated: 2,
    failed: [],
    more: false,
  });
  const next = await publishValidated(options);
  assert.equal(next.records, 2);
  assert.notEqual(first.cid, next.cid);
  assert.equal(calls.filter(([command]) => command === "transform").length, 2);
});

test("merge cleanup leaves an active run writable after publishing its first ZIP", async () => {
  const s = await setup();
  await s.addRun("r1", 1, true);
  const a = fakeAtlas();
  const options = { ...base, ...s, cli: fakeCli().cli, atlas: a.atlas };
  await publishPrepared(options);
  a.set("merged");
  await cleanupMerged(options);
  const next = join(s.prepareRoot, "r1", "prepared", "0002.zip");
  await writeFile(next, "second");
  assert.deepEqual(await preparedZips(s.prepareRoot), [next]);
  assert.equal((await publishPrepared(options)).records, 2);
});

test("bounded transformation advances past failures and retries them on the next pass", async () => {
  const s = await setup();
  await s.addRun("r1", 3);
  const [bad] = await preparedZips(s.prepareRoot);
  const { cli } = fakeCli({ [bad]: "transform" });
  const options = { ...base, ...s, cli, limit: 1 };
  const first = await transformPrepared(options);
  assert.equal(first.failed[0].zip, bad);
  assert.equal(first.validated, 0);
  assert.equal(first.more, true);
  assert.equal((await transformPrepared(options)).validated, 1);
  const last = await transformPrepared(options);
  assert.equal(last.validated, 2);
  assert.equal(last.more, false);
  const retry = await transformPrepared({ ...options, cli: fakeCli().cli });
  assert.equal(retry.validated, 3);
  assert.equal(retry.more, false);
});

test("disabling publication during a build prevents live uploads", async () => {
  const s = await setup();
  await s.addRun("r1", 1);
  const { cli, calls } = fakeCli();
  const a = fakeAtlas();
  await assert.rejects(
    publishPrepared({
      ...base,
      ...s,
      cli,
      atlas: a.atlas,
      beforeUpload: async () => {
        throw new Blocked("disabled");
      },
    }),
    /disabled/,
  );
  assert.ok(calls.some(([step]) => step === "hash"));
  assert.ok(!calls.some(([step]) => step === "upload"));
  assert.equal(a.proposals.length, 0);
});

test("a missing published record blocks replacement by an incomplete snapshot", async () => {
  const s = await setup();
  await s.addRun("r1", 1);
  const a = fakeAtlas();
  const options = { ...base, ...s, cli: fakeCli().cli, atlas: a.atlas };
  await publishPrepared(options);
  a.set("merged");
  await cleanupMerged(options);
  await rm(join(s.work, "validated", "r1-0001.zip"));
  await s.addRun("r2", 1);
  await assert.rejects(publishPrepared(options), Blocked);
});

test("a legacy pending record must be revalidated before replacement or merge cleanup", async () => {
  const s = await setup();
  await s.addRun("r1", 1);
  const [zip] = await preparedZips(s.prepareRoot);
  await mkdir(s.work);
  await writeFile(
    join(s.work, "state.json"),
    JSON.stringify({
      pending: {
        names: ["r1-0001.zip"],
        pr: "prior",
        cid: "prior",
        records: 1,
      },
      cids: ["prior"],
    }),
  );
  const a = fakeAtlas();
  const options = { ...base, ...s, cli: fakeCli().cli, atlas: a.atlas };
  await assert.rejects(publishValidated(options), Blocked);
  a.set("merged");
  await assert.rejects(cleanupMerged(options), Blocked);
  assert.equal(await exists(zip), true);
  assert.equal((await transformPrepared(options)).validated, 1);
  assert.equal((await cleanupMerged(options)).outcome, "deleted");
});

test("disabling a county stops publication and retains only fully uploaded snapshots", async () => {
  const s = await setup();
  const { cli, calls } = fakeCli();
  const a = fakeAtlas();
  const options = { ...base, ...s, cli, atlas: a.atlas };
  await s.addRun("r1", 1);
  await publishPrepared(options);
  await s.addRun("r2", 2);
  const uploads = () => calls.filter(([step]) => step === "upload").length;
  // Stop after the CAR, then after both the CAR and tables, before the PR.
  for (const stopAfter of [1, 2]) {
    calls.length = 0;
    await assert.rejects(
      publishPrepared({
        ...options,
        beforeUpload: async () => {
          if (uploads() === stopAfter) throw new Blocked("disabled");
        },
      }),
      /disabled/,
    );
    assert.equal(uploads(), stopAfter);
    assert.equal(await uploadedRecords(s.work), stopAfter === 2 ? 3 : 1);
    assert.equal(a.proposals.length, 1);
  }
});

test("a merged Atlas proposal with a lost response is recognized after restart", async () => {
  const s = await setup();
  await s.addRun("r1", 1);
  const { cli, calls } = fakeCli();
  let page: CountyPage | null = null;
  const atlas: AtlasClient = {
    page: async () => page,
    propose: async ({ content }) => {
      page = JSON.parse(content);
      throw Error("lost reply");
    },
  };
  const options = { ...base, ...s, cli, atlas };
  await assert.rejects(publishPrepared(options), /lost reply/);
  assert.equal(await uploadedRecords(s.work), 1);
  calls.length = 0;
  assert.equal((await publishValidated(options)).outcome, "unchanged");
  assert.ok(!calls.some(([step]) => step === "upload"));
  calls.length = 0;
  await publishValidated(options);
  assert.deepEqual(calls, []);
  assert.deepEqual(await preparedZips(s.prepareRoot), []);
  await s.addRun("r2", 1);
  assert.equal(
    (await publishPrepared({ ...options, atlas: fakeAtlas(page).atlas }))
      .records,
    2,
  );
});

test("new inputs with the same group CID join the pending snapshot without another upload", async () => {
  const s = await setup();
  const a = fakeAtlas();
  const { cli, calls } = fakeCli();
  const options = { ...base, ...s, cli, atlas: a.atlas };
  await s.addRun("r1", 1);
  await publishPrepared(options);
  await s.addRun("r2", 1);
  const same = await publishPrepared({
    ...options,
    cli: async (args) => {
      // Simulate the hasher identifying a duplicate record.
      if (args[0] !== "hash") return cli(args);
      await writeFile(args[args.indexOf("--output-car") + 1], "r1-0001.zip");
      return { ok: true, report: {} };
    },
  });
  assert.equal(same.outcome, "unchanged");
  assert.equal(await uploadedRecords(s.work), 2);
  assert.equal(a.proposals.length, 1);
  calls.length = 0;
  assert.equal((await publishValidated(options)).records, 2);
  assert.deepEqual(calls, []);
  assert.equal((await preparedZips(s.prepareRoot)).length, 2);
  a.set("merged");
  await cleanupMerged(options);
  assert.deepEqual(await preparedZips(s.prepareRoot), []);
});

test("record days group each run's records by date and remember failed transforms", async () => {
  const s = await setup();
  await s.addRun("2026-12-16-backfill-full", 2);
  await s.addRun("2026-12-15-backfill-full", 2);
  const zips = await preparedZips(s.prepareRoot);
  const bad = zips.find(
    (zip) => zip.includes("2026-12-15") && zip.endsWith("0002.zip"),
  )!;
  const options = { ...base, ...s, atlas: fakeAtlas().atlas };
  await transformPrepared({
    ...options,
    cli: fakeCli({ [bad]: "transform" }).cli,
  });
  const first = await recordDays(s.prepareRoot, s.work);
  assert.deepEqual(first.days["2026-12-15"], {
    records: [
      "2026-12-15-backfill-full-0001.zip",
      "2026-12-15-backfill-full-0002.zip",
    ],
    validated: ["2026-12-15-backfill-full-0001.zip"],
    failed: ["2026-12-15-backfill-full-0002.zip"],
  });
  assert.equal(first.days["2026-12-16"].validated.length, 2);
  assert.deepEqual([first.uploaded, first.published], [[], []]);
  await transformPrepared({ ...options, cli: fakeCli().cli });
  const second = await recordDays(s.prepareRoot, s.work);
  assert.deepEqual(second.days["2026-12-15"].failed, []);
  assert.equal(second.days["2026-12-15"].validated.length, 2);
});

test("a single-group build refused for lack of space keeps its inputs and succeeds later", async () => {
  const s = await setup();
  await s.addRun("r1", 1);
  const { cli, calls } = fakeCli();
  let full = true;
  const publish = () =>
    publishPrepared({
      ...base,
      ...s,
      cli: async (args, ...rest) => {
        if (args[0] === "hash") {
          assert.deepEqual(args.slice(-2), ["--keep-free", "7000000000"]);
          if (full) return noRoom;
        }
        return cli(args, ...rest);
      },
      atlas: fakeAtlas().atlas,
      reserveGB: 7,
    });
  await assert.rejects(publish(), { message: NO_ROOM });
  assert.equal((await readdir(join(s.work, "validated"))).length, 1);
  assert.ok(!calls.some(([name]) => name === "upload"));
  full = false;
  assert.equal((await publish()).outcome, "published");
});

test("successful legacy proposals reclaim the table and hash workspaces and keep validated inputs", async () => {
  for (const cleanBuildFiles of [true, false]) {
    const s = await setup();
    await s.addRun("r1", 1);
    const { cli } = fakeCli();
    const { atlas } = fakeAtlas();
    const out = join(s.work, "out");
    const result = await publishPrepared({
      ...base,
      ...s,
      cli,
      cleanBuildFiles,
      atlas: {
        ...atlas,
        propose: async (proposal) => {
          for (const dir of ["tables", "hashed"])
            await mkdir(join(out, dir), { recursive: true });
          return atlas.propose!(proposal);
        },
      },
    });
    assert.equal(result.outcome, "published");
    for (const dir of ["tables", "hashed"])
      assert.equal((await readdir(out)).includes(dir), !cleanBuildFiles);
    assert.deepEqual(await readdir(join(s.work, "validated")), ["r1-0001.zip"]);
  }
});

test("both uploads allow 100 GB at 8 MB/s with a finite deadline", async () => {
  const deadlines: number[] = [];
  await uploadGroupArtifacts({
    context: "pinal.county",
    cli: async (_, timeout) => {
      deadlines.push(timeout ?? 3600000);
      return { ok: true, report: {} };
    },
    car: "county.car",
    tablesDir: "tables",
    outDir: "out",
  });
  assert.equal(deadlines.length, 2);
  for (const ms of deadlines) assert.ok(ms > 12500000 && ms < Infinity);
});

test("upload errors are detailed once locally and short in status", async (t) => {
  const warn = t.mock.method(console, "warn", () => {});
  await assert.rejects(
    uploadGroupArtifacts({
      context: "pinal.county",
      car: "county.car",
      tablesDir: "tables",
      outDir: "out",
      cli: async () => ({
        ok: false,
        report: {
          token: "SECRET",
          Authorization: "Basic SECRET",
          proxy: "http://u:SECRET@proxy",
          stderr:
            '{"Authorization":"Basic SECRET", "access_token":"SECRET"}\n--token SECRET',
          error:
            "https://host/file?X-Amz-Signature=SECRET&other=SECRET\n" +
            "x".repeat(400) +
            " broken pipe",
          error_kind: "late_failure",
          extra: "é".repeat(20000),
        },
      }),
    }),
    (error: Error) =>
      !/SECRET|late_failure/.test(error.message) && error.message.length < 350,
  );
  assert.equal(warn.mock.callCount(), 1);
  const line = String(warn.mock.calls[0].arguments[0]);
  assert.match(
    line,
    /\[local-cli\].*pinal.county.*upload.*broken pipe.*late_failure/,
  );
  assert.doesNotMatch(line, /SECRET|\n/);
  assert.ok(Buffer.byteLength(line) <= 16384);
});

test("a crashed upload logs its CLI report but throws only the summary", async (t) => {
  const warn = t.mock.method(console, "warn", () => {});
  await assert.rejects(
    uploadGroupArtifacts({
      context: "pinal.county",
      car: "a",
      tablesDir: "b",
      outDir: "c",
      cli: async () => {
        throw new Error("could not run", {
          cause: {
            stdout: '{"error_kind":"upload_failed"}',
            stderr: "x".repeat(400) + "lost connection",
          },
        });
      },
    }),
    /could not run/,
  );
  assert.equal(warn.mock.callCount(), 1);
  assert.match(
    String(warn.mock.calls[0].arguments[0]),
    /upload_failed.*lost connection/,
  );
});

test("the upload deadline stops a CLI that ignores termination", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "hung-upload-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const bin = join(dir, "elephant-cli");
  await writeFile(bin, "#!/bin/sh\ntrap '' TERM\nexec sleep 1\n", {
    mode: 0o755,
  });
  await assert.rejects(
    elephantCli(bin)(["upload", "a.car"], 100, {
      IPFS_API: "https://ipfs.example",
    }),
    (e: Error) => (e.cause as { signal: string }).signal === "SIGKILL",
  );
});

for (const args of [
  ["upload", "a.car"],
  ["prepare", "assemble"],
])
  test(`${args.join(" ")} ends with the node that started it`, async (t) => {
    const dir = await mkdtemp(join(tmpdir(), "orphan-upload-"));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const bin = join(dir, "elephant-cli");
    await writeFile(bin, '#!/bin/sh\necho $$ > "$0.pid"\nexec sleep 20\n', {
      mode: 0o755,
    });
    const source = new URL("../src/mortgage-publish.ts", import.meta.url).href;
    await promisify(execFile)(process.execPath, [
      "--input-type=module",
      "--eval",
      `const { elephantCli } = await import(${JSON.stringify(source)});
     const { existsSync, readFileSync } = await import("node:fs");
     elephantCli(${JSON.stringify(bin)})(${JSON.stringify(args)}, 20000, {
       IPFS_API: "https://ipfs.example",
     });
     const pid = ${JSON.stringify(bin + ".pid")};
     setInterval(() => {
       if (existsSync(pid) && readFileSync(pid, "utf8")) process.exit(0);
     }, 10);`,
    ]);
    const pid = Number(await readFile(bin + ".pid", "utf8"));
    const alive = () => {
      try {
        return process.kill(pid, 0);
      } catch {
        return false;
      }
    };
    for (let i = 0; alive() && i < 100; i++) await wait(20);
    assert.equal(alive(), false);
  });
