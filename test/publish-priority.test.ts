import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import {
  mkdir,
  readFile,
  readdir,
  rename,
  stat,
  writeFile,
} from "node:fs/promises";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import AdmZip from "adm-zip";
import { readConfig } from "../src/config.ts";
import type { Cli } from "../src/mortgage-publish.ts";
import type { SharedPublisherStatus } from "../src/shared-publisher.ts";
import {
  cliFlag,
  COMMIT_A,
  COMMIT_B,
  fakeAtlas,
  fakePublishCli,
  HOURLY_LIVE,
  pacing,
  seedValidatedOutput,
  setupSharedNode,
  sha256,
  tmpRoot,
  writeOwner,
} from "./shared-input-harness.ts";

const WEB = "property";
const CSV = "roll_property";
type Parcel = string | number;

/** An output ZIP the way elephant-cli transform writes one: linked files. */
function outputZip(parcel: Parcel | undefined, facts: string) {
  const zip = new AdmZip();
  const add = (name: string, value: object) =>
    zip.addFile(name, Buffer.from(JSON.stringify(value)));
  add("property.json", { parcel_identifier: parcel, facts });
  add("address.json", { unnormalized_address: "1 Main St" });
  add("property_has_address.json", {
    from: { "/": "./property.json" },
    to: { "/": "./address.json" },
  });
  // No part of the record, because no relationship links to it.
  add("stray.json", { parcel_identifier: "stray" });
  add("county.json", {
    label: "County",
    relationships: {
      property_has_address: { "/": "property_has_address.json" },
    },
  });
  return zip.toBuffer();
}

function varint(n: number): number[] {
  return n < 128 ? [n] : [(n & 127) | 128, ...varint(n >>> 7)];
}

/** A CAR of packed records, with a source document's raw block before each. */
function carOf(records: Map<Parcel, string>) {
  const block = (codec: number[], data: Buffer) => {
    const digest = createHash("sha256").update(data).digest();
    const cid = Buffer.from([1, ...codec, 0x12, 0x20, ...digest]);
    return [Buffer.from(varint(cid.length + data.length)), cid, data];
  };
  const json = (value: object) =>
    block([0xa9, 0x02], Buffer.from(JSON.stringify(value)));
  const header = Buffer.from("a header is skipped");
  return Buffer.concat([
    Buffer.from(varint(header.length)),
    header,
    ...[...records].flatMap(([parcel_identifier, facts]) => [
      ...block([0x55], Buffer.from("source of " + facts.repeat(50))),
      ...json({
        entities: { bafyA: { parcel_identifier, facts }, bafyB: { n: null } },
        label: "County",
        relationships: {},
      }),
    ]),
    ...json({ groups: [] }),
  ]);
}

async function makeNode(
  t: TestContext,
  priority: string[] | null = [WEB, CSV],
  producers = [WEB, CSV],
  identified = true,
) {
  const root = await tmpRoot(t, "priority-");
  const list = join(root, "list.csv");
  await writeFile(list, "parcel_id\n100\n");
  const report = {
    command: "prepare",
    operation: "plan",
    input: { state: "AZ", county: "pinal", data_groups: ["County"] },
    version: 1,
    config_commit: COMMIT_A,
    ...(identified && {
      publication_identities: { County: ["parcel_identifier"] },
    }),
    ...producing(producers),
  };
  function producing(ids: string[]) {
    const all = {
      [WEB]: ["assessor", "direct"],
      [CSV]: ["roll", "bulk"],
      other: ["roll", "bulk"],
    };
    const used = ids.map((id) => [id, ...all[id as keyof typeof all]]);
    return {
      sources: Object.fromEntries(
        used.map(([, source, mode]) => [
          source,
          { mode, host: "assessor.pinal.example.org" },
        ]),
      ),
      datasets: Object.fromEntries(
        used.map(([id, source]) => ["of_" + id, { sources: [source] }]),
      ),
      transforms: Object.fromEntries(
        ids.map((id) => [id, { dataset: "of_" + id }]),
      ),
      publications: { County: ids },
    };
  }

  const fake = fakePublishCli(report);
  /** What each CAR holds, by its root. */
  const cars = new Map<string, Map<Parcel, string>>();
  const batches: string[][] = [];
  async function addCar(path: string, records: Map<Parcel, string>) {
    await writeFile(path, carOf(records));
    const cid = "bagu" + sha256(await readFile(path, "utf8")).slice(0, 16);
    cars.set(cid, records);
    return cid;
  }
  let duringBuild = () => {};
  let uploadFails = false;
  const failure = (error: string) => ({ ok: false, report: { error } });
  const cli: Cli = async (args) => {
    if (args[0] === "hash" && args.includes("--identity-field")) {
      const batch = new Map<Parcel, string>();
      for (const name of await readdir(args[1])) {
        const { parcel_identifier: id, facts } = JSON.parse(
          new AdmZip(join(args[1], name)).readAsText("property.json"),
        );
        if (batch.has(id) && batch.get(id) !== facts)
          return failure(`duplicate identity (${id}) in input batch`);
        batch.set(id, facts);
      }
      if (!batch.size) return failure("a CAR requires at least one record");
      batches.push([...batch.values()].sort());
      duringBuild();
      const baseCid = args.includes("--base-cid")
        ? cliFlag(args, "--base-cid")
        : null;
      const base = baseCid ? cars.get(baseCid)! : new Map<Parcel, string>();
      const records = new Map([...base, ...batch]);
      const cid = await addCar(cliFlag(args, "--output-car"), records);
      const added = records.size - base.size;
      return {
        ok: true,
        report: {
          identity_fields: ["parcel_identifier"],
          base_cid: baseCid,
          car: { root: cid },
          records: {
            total: records.size,
            added,
            updated: batch.size - added,
            unchanged: 0,
            preserved: records.size - batch.size,
          },
        },
      };
    }
    if (args[0] === "validate" && args[1].endsWith(".car")) {
      const cid = "bagu" + sha256(await readFile(args[1], "utf8")).slice(0, 16);
      const valid =
        !args.includes("--expected-root") ||
        cliFlag(args, "--expected-root") === cid;
      const data_groups = cars.get(cid)?.size;
      return { ok: valid, report: { valid, root: cid, data_groups } };
    }
    if (args[0] === "upload" && uploadFails) {
      uploadFails = false;
      return failure("IPFS is down");
    }
    return fake.cli(args);
  };

  const atlas = fakeAtlas();
  const { cfg, h, runtime, ownerFile } = await setupSharedNode(
    root,
    "pinal",
    {
      state: "AZ",
      hosts: ["assessor.pinal.example.org"],
      dataGroups: ["County"],
      sources: { assessor: { list, pacing } },
      publish: {
        ...HOURLY_LIVE,
        ...(priority && { priority: { County: priority } }),
      },
    },
    cli,
    undefined,
    atlas.atlas,
  );
  t.after(() => runtime.close());
  const fleet = async () => {
    await h.invoke("HarvestFleet", "studio", "reconcile");
    return h.invoke<{ counties: Record<string, string> }>(
      "HarvestFleet",
      "studio",
      "status",
    );
  };
  await fleet();
  const call = (method: string) =>
    h.invoke<SharedPublisherStatus>(
      "SharedPublisher",
      "04021~county",
      method,
      {},
    );
  const dir = join(root, "publish-shared", "04021", "county");
  let outputs = 0;
  return {
    root,
    dir,
    atlas,
    batches,
    fleet,
    report,
    uploads: fake.uploads,
    setPriority(order?: string[]) {
      const { priority: _, ...rest } = cfg.counties.pinal.publish!;
      cfg.counties.pinal.publish = {
        ...rest,
        ...(order && { priority: { County: order } }),
      };
    },
    addCar,
    /** Atlas already has this CAR, from someone else. */
    async adopt(cid: string) {
      atlas.pages.set("counties/AZ/pinal.json", {
        fips: "04021",
        state: "AZ",
        county: "pinal",
        groups: { county: { cid, schema: "schema", tables: "tables" } },
      });
      await mkdir(join(dir, "cars"), { recursive: true });
      await rename(join(root, "foreign.car"), join(dir, "cars", cid + ".car"));
      cfg.counties.pinal.publish!.allowReplace = true;
    },
    failUpload() {
      uploadFails = true;
    },
    duringBuild(change: () => void) {
      duringBuild = () => {
        change();
        duringBuild = () => {};
      };
    },
    run: () => call("run"),
    status: () => call("status"),
    /** Finishes a transform: `facts` is what the record then says. */
    async output(
      transformId: string,
      parcel: Parcel | undefined,
      facts: string,
      recordKey = `${transformId}-${parcel}`,
    ) {
      const { archive } = await seedValidatedOutput({
        root,
        transformId,
        datasetId: "of_" + transformId,
        recordKey,
        payload: outputZip(parcel, facts),
        runId: `run-${++outputs}`,
        configCommit: report.config_commit,
        generation: cfg.counties.pinal.generation,
      });
      return join(root, archive.location);
    },
    /** The run must propose or keep a PR; `merge` puts it on Atlas. */
    async publishes(settle: "merged" | "closed" | "open" = "merged") {
      const s = await call("run");
      assert.equal(s.stage, "published", s.error);
      atlas.setPrStatus(s.pending!.pr, settle);
      return Object.fromEntries(cars.get(s.pending!.cid)!);
    },
    async repin(ids: string[], commit = COMMIT_B) {
      for (const sourceId of ["assessor", "roll"])
        await h.invoke("HarvestFleet", "studio", "sourceDone", {
          name: "pinal",
          sourceId,
          again: false,
        });
      Object.assign(report, producing(ids), { config_commit: commit });
      const generation = ++cfg.counties.pinal.generation;
      await writeOwner(ownerFile, "studio", generation);
      return fleet();
    },
  };
}

test("the preferred producer's record is the only one published when both arrive together", async (t) => {
  const node = await makeNode(t);
  const csv = await node.output(CSV, "100", "csv 100");
  await node.output(WEB, "100", "web 100");
  await node.output(CSV, "200", "csv 200");
  assert.deepEqual(await node.publishes(), { 100: "web 100", 200: "csv 200" });
  assert.ok((await stat(csv)).isFile());
});

test("a slower preferred record replaces the published one, and a newer one from the other producer changes nothing", async (t) => {
  const node = await makeNode(t);
  await node.output(CSV, "100", "csv 100");
  await node.output(CSV, "200", "csv 200");
  assert.deepEqual(await node.publishes(), { 100: "csv 100", 200: "csv 200" });

  // Nothing came from the website for 200, so its bulk record stays.
  await node.output(WEB, "100", "web 100");
  assert.deepEqual(await node.publishes(), { 100: "web 100", 200: "csv 200" });
  assert.deepEqual(node.batches.at(-1), ["web 100"]);

  await node.output(CSV, "100", "newer csv 100");
  const uploads = node.uploads.length;
  assert.equal((await node.run()).stage, "unchanged");
  assert.equal(node.uploads.length, uploads);

  await node.output(CSV, "200", "newer csv 200");
  assert.deepEqual(await node.publishes(), {
    100: "web 100",
    200: "newer csv 200",
  });
  assert.deepEqual(node.batches.at(-1), ["newer csv 200"]);

  await node.output(WEB, "100", "newer web 100");
  assert.deepEqual(await node.publishes(), {
    100: "newer web 100",
    200: "newer csv 200",
  });
});

test("the other producer only adds records the preferred one lacks", async (t) => {
  const node = await makeNode(t);
  await node.output(WEB, "100", "web 100");
  assert.deepEqual(await node.publishes(), { 100: "web 100" });
  await node.output(CSV, "100", "csv 100");
  await node.output(CSV, "200", "csv 200");
  assert.deepEqual(await node.publishes(), { 100: "web 100", 200: "csv 200" });
  assert.deepEqual(node.batches.at(-1), ["csv 200"]);
});

test("without a priority a group publishes as before", async (t) => {
  const node = await makeNode(t, null);
  await node.output(WEB, "100", "web 100");
  assert.deepEqual(await node.publishes(), { 100: "web 100" });
  await node.output(CSV, "100", "csv 100");
  assert.deepEqual(await node.publishes(), { 100: "csv 100" });
  await node.output(WEB, "200", "web 200");
  await node.output(CSV, "200", "csv 200");
  const { stage, error } = await node.run();
  assert.equal(stage, "failed");
  assert.match(error!, /duplicate identity/);
});

test("both producers' outputs stay on disk after they are published, and a new config version keeps the result", async (t) => {
  const node = await makeNode(t);
  const kept = [
    await node.output(CSV, "100", "csv 100"),
    await node.output(CSV, "200", "csv 200"),
  ];
  await node.publishes();
  kept.push(await node.output(WEB, "100", "web 100"));
  await node.publishes();
  assert.equal((await node.run()).stage, "unchanged");
  for (const zip of kept) assert.ok((await stat(zip)).isFile(), zip);

  // The new version makes the bulk records first, all of them again.
  await node.repin([WEB, CSV]);
  await node.output(CSV, "100", "csv 100 again");
  const uploads = node.uploads.length;
  assert.equal((await node.run()).stage, "unchanged");
  assert.equal(node.uploads.length, uploads);
  await node.output(CSV, "300", "csv 300");
  assert.deepEqual(await node.publishes(), {
    100: "web 100",
    200: "csv 200",
    300: "csv 300",
  });
});

const gone = (path: string) =>
  assert.rejects(stat(path), { code: "ENOENT" }, path);

test("records published before the priority, their ZIPs deleted, are not replaced by the other producer", async (t) => {
  const node = await makeNode(t, null, [WEB]);
  const zip = await node.output(WEB, "100", "web 100");
  await node.publishes();
  await node.run();
  await gone(zip);

  node.setPriority([WEB, CSV]);
  await node.repin([WEB, CSV]);
  await node.output(CSV, "100", "csv 100");
  assert.equal((await node.run()).stage, "unchanged");
  await node.output(CSV, "200", "csv 200");
  assert.deepEqual(await node.publishes(), { 100: "web 100", 200: "csv 200" });
  await node.output(WEB, "100", "newer web 100");
  assert.deepEqual(await node.publishes(), {
    100: "newer web 100",
    200: "csv 200",
  });
});

test("only the preferred producer replaces records in a CAR this node did not publish", async (t) => {
  const node = await makeNode(t);
  const cid = await node.addCar(
    join(node.root, "foreign.car"),
    new Map([
      ["100", "theirs 100"],
      ["200", "theirs 200"],
    ]),
  );
  await node.adopt(cid);
  await node.output(CSV, "100", "csv 100");
  await node.output(WEB, "200", "web 200");
  await node.output(CSV, "300", "csv 300");
  assert.deepEqual(await node.publishes(), {
    100: "theirs 100",
    200: "web 200",
    300: "csv 300",
  });
});

test("records of the other producer from before the priority can still be refreshed until the preferred one arrives", async (t) => {
  const node = await makeNode(t, null, [CSV]);
  const zip = await node.output(CSV, "100", "csv 100");
  await node.output(CSV, "200", "csv 200");
  await node.publishes();
  await node.run();
  await gone(zip);

  node.setPriority([WEB, CSV]);
  await node.repin([WEB, CSV]);
  await node.output(CSV, "100", "newer csv 100");
  assert.deepEqual(await node.publishes(), {
    100: "newer csv 100",
    200: "csv 200",
  });
  await node.output(WEB, "200", "web 200");
  await node.output(CSV, "200", "newer csv 200");
  assert.deepEqual(await node.publishes(), {
    100: "newer csv 100",
    200: "web 200",
  });
});

test("a priority can name a producer before the county manifest has it", async (t) => {
  // Lake County: the website transform exists, the bulk one comes later.
  const node = await makeNode(t, [WEB, CSV], [WEB]);
  assert.doesNotMatch((await node.fleet()).counties.pinal, /error/);
  await node.output(WEB, "100", "web 100");
  assert.deepEqual(await node.publishes(), { 100: "web 100" });
  assert.equal((await node.run()).stage, "unchanged");

  const { counties } = await node.repin([WEB, CSV]);
  assert.doesNotMatch(counties.pinal, /error/);
  await node.output(CSV, "100", "csv 100");
  await node.output(CSV, "200", "csv 200");
  assert.deepEqual(await node.publishes(), { 100: "web 100", 200: "csv 200" });
});

test("a priority must cover every producer of a group whose records have an identity", async (t) => {
  await t.test("producer left out", async (t) => {
    const node = await makeNode(t, [WEB, CSV], [WEB, CSV, "other"]);
    assert.match(
      (await node.fleet()).counties.pinal,
      /error.*publish\.priority.*County.*other/,
    );
  });
  await t.test("records without an identity", async (t) => {
    const node = await makeNode(t, [WEB, CSV], [WEB, CSV], false);
    assert.match(
      (await node.fleet()).counties.pinal,
      /error.*publish\.priority.*County.*publication_identities/,
    );
  });
  await t.test("new config version with a producer left out", async (t) => {
    const node = await makeNode(t);
    await node.output(WEB, "100", "web 100");
    await node.publishes();
    const { counties } = await node.repin([WEB, CSV, "other"]);
    assert.match(counties.pinal, /publish\.priority.*other/);
  });
});

test("the priority cannot be removed while it holds outputs back", async (t) => {
  const node = await makeNode(t);
  await node.output(WEB, "100", "web 100");
  await node.output(CSV, "100", "csv 100");
  await node.publishes();
  node.setPriority();
  const blocked = await node.run();
  assert.equal(blocked.stage, "blocked");
  assert.match(blocked.error!, /publish\.priority was removed.*1 output/);

  // Without the other producer nothing can replace the preferred record.
  await node.repin([WEB]);
  await node.output(WEB, "100", "newer web 100");
  assert.deepEqual(await node.publishes(), { 100: "newer web 100" });

  // Without the priority the newest output counts again.
  await node.repin([WEB, CSV], "c".repeat(40));
  await node.output(CSV, "100", "newer csv 100");
  assert.deepEqual(await node.publishes(), { 100: "newer csv 100" });
});

test("a reversed priority publishes the other producer's record", async (t) => {
  const node = await makeNode(t);
  await node.output(WEB, "100", "web 100");
  await node.output(WEB, "200", "web 200");
  await node.output(CSV, "100", "csv 100");
  assert.deepEqual(await node.publishes(), { 100: "web 100", 200: "web 200" });
  node.setPriority([CSV, WEB]);
  assert.deepEqual(await node.publishes(), { 100: "csv 100", 200: "web 200" });
  assert.deepEqual(node.batches.at(-1), ["csv 100"]);
});

test("a preferred record that arrives while a PR is open or after it was closed takes its place", async (t) => {
  const node = await makeNode(t);
  await node.output(CSV, "100", "csv 100");
  await node.output(CSV, "200", "csv 200");
  await node.publishes("open");
  await node.output(WEB, "100", "web 100");
  assert.deepEqual(await node.publishes("closed"), {
    100: "web 100",
    200: "csv 200",
  });
  await node.output(WEB, "200", "web 200");
  assert.deepEqual(await node.publishes(), { 100: "web 100", 200: "web 200" });
});

test("a PR from before the priority that replaces preferred records stops the group until it is closed", async (t) => {
  const node = await makeNode(t, null);
  await node.output(WEB, "100", "web 100");
  await node.publishes();
  await node.output(CSV, "100", "csv 100");
  await node.publishes("open");
  const { pr } = (await node.status()).pending!;

  node.setPriority([WEB, CSV]);
  const blocked = await node.run();
  assert.equal(blocked.stage, "blocked");
  assert.ok(blocked.error!.includes(pr), blocked.error);
  node.atlas.setPrStatus(pr, "closed");
  assert.equal((await node.run()).stage, "unchanged");
});

test("a priority changed during a build stops it before the upload", async (t) => {
  const node = await makeNode(t);
  await node.output(WEB, "100", "web 100");
  await node.output(CSV, "100", "csv 100");
  node.duringBuild(() => {
    node.setPriority([CSV, WEB]);
  });
  await node.run();
  assert.equal(node.uploads.length, 0);
  assert.equal(node.atlas.proposals.length, 0);
  assert.deepEqual(await node.publishes(), { 100: "csv 100" });
});

test("outputs held back do not count as waiting for publication", async (t) => {
  const node = await makeNode(t);
  await node.output(CSV, "100", "csv 100");
  await node.output(CSV, "200", "csv 200");
  await node.publishes();
  await node.output(WEB, "100", "web 100");
  await node.publishes();
  await node.run();
  const { mined } = await node.status();
  assert.deepEqual(mined, {
    records: 2,
    published: 2,
    withheld: 1,
    pinCursor: 3,
  });
});

test("an output without its identity stops the group and names the output", async (t) => {
  const node = await makeNode(t);
  await node.output(WEB, "100", "web 100");
  await node.output(CSV, undefined, "csv ?");
  const { stage, error } = await node.run();
  assert.equal(stage, "blocked");
  assert.match(error!, /parcel_identifier.*roll_property/);
  assert.equal(node.uploads.length, 0);
});

test("a priority needs an ordered list of different transforms for a group of a shared-input county", () => {
  const read = (priority: unknown, county: object) =>
    readConfig(
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root: "/tmp/archive" },
        counties: {
          pinal: {
            owner: "studio",
            state: "AZ",
            hosts: ["assessor.pinal.example.org"],
            publish: { enabled: true, priority },
            ...county,
          },
        },
      }),
    ).counties.pinal.publish?.priority;
  const shared = { dataGroups: ["County", "Sales History"] };
  // LA County, before its manifest has county_roll.
  const priority = { County: ["county", "county_roll"] };
  assert.deepEqual(read(priority, shared), priority);
  assert.equal(read(undefined, shared), undefined);
  for (const [bad, message] of [
    [{ County: ["county"] }, /priority/],
    [{ County: ["county", "county"] }, /Duplicate transform/],
    [{ Tax: ["tax", "tax_roll"] }, /Tax is not in dataGroups/],
    [{ county: ["county", "county_roll"] }, /Invalid key/],
  ] as const)
    assert.throws(() => read(bad, shared), message);
  assert.throws(
    () => read(priority, { list: "/tmp/list.csv" }),
    /publish\.priority requires dataGroups/,
  );
});

test("when both producers published before the priority, neither record is taken for the other's", async (t) => {
  const node = await makeNode(t, null);
  const zip = await node.output(CSV, "100", "csv 100");
  await node.publishes();
  await node.output(WEB, "100", "web 100");
  await node.publishes();
  await node.run();
  await gone(zip);

  node.setPriority([WEB, CSV]);
  await node.output(CSV, "100", "newer csv 100");
  assert.equal((await node.run()).stage, "unchanged");
  await node.output(WEB, "100", "newer web 100");
  assert.deepEqual(await node.publishes(), { 100: "newer web 100" });
});

test("a failed upload is repeated with the same decision", async (t) => {
  const node = await makeNode(t);
  await node.output(CSV, "100", "csv 100");
  await node.publishes();
  await node.output(WEB, "100", "web 100");
  await node.output(CSV, "100", "newer csv 100");
  node.failUpload();
  assert.equal((await node.run()).stage, "failed");
  assert.deepEqual(await node.publishes(), { 100: "web 100" });
});
