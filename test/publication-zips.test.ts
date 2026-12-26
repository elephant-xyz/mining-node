import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { existsSync } from "node:fs";
import {
  lstat,
  mkdir,
  mkdtemp,
  readFile,
  readdir,
  rm,
  symlink,
  unlink,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { test, type TestContext } from "node:test";
import { Worker } from "node:worker_threads";
import {
  ArtifactIntegrityError,
  MissingArtifact,
} from "../src/artifact-store.ts";
import {
  sourceArchiveKey,
  transformArtifactKey,
  transformOutputKey,
} from "../src/input-state.ts";
import { Blocked } from "../src/mortgage-publish.ts";
import { publicationSlotKey } from "../src/publication-handoff.ts";
import type { GatherInput } from "../src/publication-zips.ts";
import {
  SharedPublisherCatalog,
  type CatalogWork,
} from "../src/shared-publisher-catalog.ts";
import { COMMIT_A, PINAL } from "./shared-input-harness.ts";

const { fips } = PINAL;
const sha256 = (text: string) =>
  createHash("sha256").update(text).digest("hex");

/** A catalog with real ZIPs: `count` records and one adopted loan. */
async function publication(t: TestContext, count: number) {
  const root = await mkdtemp(join(tmpdir(), "publication-zips-"));
  const work = join(root, "work");
  const list = join(root, "inputs.tsv");
  const put = async (path: string, text: string) => {
    await mkdir(dirname(path), { recursive: true });
    await writeFile(path, text);
    return { sha256: sha256(text), bytes: text.length };
  };
  const works: CatalogWork[] = [];
  for (let i = 1; i <= count; i++) {
    const recordKey = "p-" + i;
    const artifact = {
      fips,
      configCommit: COMMIT_A,
      datasetId: "parcels",
      transformId: "property",
      publicationGroup: "County",
      inputArchiveId: sourceArchiveKey({
        fips,
        sourceId: "assessor",
        configCommit: COMMIT_A,
        runId: "run-1",
        recordIndex: i,
      }),
    };
    const location = transformArtifactKey(artifact);
    works.push({
      county: PINAL,
      publicationGroup: "County",
      configCommit: COMMIT_A,
      archive: {
        kind: "storage",
        location,
        ...(await put(join(root, location), "zip " + i)),
      },
      producer: {
        datasetId: "parcels",
        transformId: "property",
        scriptPath: "handler.js",
        scriptSha256: sha256("handler"),
      },
      lineage: {
        inputArchiveId: artifact.inputArchiveId,
        inputKind: "source",
        sourceId: "assessor",
        runId: "run-1",
        recordKey,
        recordIndex: i,
      },
      cliVersion: "2.11.0-test",
      workId: transformOutputKey(artifact),
      slotId: publicationSlotKey({ ...artifact, recordKey }),
      recordedAt: i,
    });
  }
  const catalog = (await SharedPublisherCatalog.open(work))!;
  t.after(async () => {
    await catalog.close();
    await rm(root, { recursive: true, force: true });
  });
  const loan = "loan-1.zip";
  await catalog.saveLegacyAdoption({
    adoption: { checked: true },
    legacyRecords: {
      [loan]: await put(join(work, "legacy-validated", loan), "loan"),
    },
  });
  await catalog.switchPin(COMMIT_A);
  await catalog.ingestPage({
    pageOffset: 0,
    pageLength: count,
    items: works.map((slot, idx) => ({ idx, slot })),
  });
  const zips = {
    key: fips + "~county",
    county: PINAL,
    publicationGroup: "County",
    storageRoot: root,
  };
  const gatherWith = (
    from: SharedPublisherCatalog,
    input: Partial<GatherInput> = {},
  ) =>
    from.gatherZips({
      ...zips,
      list,
      mode: "effective",
      leave: new Set(),
      verify: true,
      ...input,
    });
  const gather = (input?: Partial<GatherInput>) => gatherWith(catalog, input);
  const zipOf = (i: number) => join(root, works[i].archive.location);
  const left = async () => (await readdir(dirname(zipOf(0)))).length;
  /** The lines of the list so far, which then starts again. */
  const listed = async () => {
    const lines = (await readFile(list, "utf8")).split("\n").slice(0, -1);
    await rm(list);
    return lines.map((line) => line.split("\t")).sort();
  };
  return {
    catalog,
    works,
    loan,
    zips,
    gather,
    gatherWith,
    zipOf,
    left,
    work,
    listed,
  };
}

test("the ZIPs of a build are gathered and deleted outside the main thread, page by page", async (t) => {
  const n = await publication(t, 600);
  const { catalog, zips } = n;
  const { snapshotHash, changedCount } = await catalog.computeSnapshotSummary();
  const inThread: string[] = [];
  const { postMessage } = Worker.prototype;
  t.mock.method(
    Worker.prototype,
    "postMessage",
    function (this: Worker, message: { method?: string } | null) {
      if (message?.method) inThread.push(message.method);
      return postMessage.call(this, message);
    },
  );
  const { workId } = n.works[0];
  assert.deepEqual(await n.gather({ leave: new Set([workId]) }), {
    added: 600,
    missing: [],
  });
  const some = await n.listed();
  assert.equal((await n.gather()).added, 601);
  const all = await n.listed();
  const lines = n.works.map((w, i) => [w.slotId + ".zip", n.zipOf(i)]);
  lines.push(["l-" + n.loan, join(n.work, "legacy-validated", n.loan)]);
  assert.deepEqual(all, lines.sort());
  assert.deepEqual(
    some,
    all.filter(([, path]) => path !== n.zipOf(0)),
  );

  catalog.carBuilds("scope");
  await catalog.commitNewestCar(
    { cid: "cid", records: 601, atlasCid: null },
    { snapshotHash, configCommit: COMMIT_A, slotCount: 601, changedCount },
    1000,
  );
  // This one is not what the CAR has.
  await writeFile(n.zipOf(3), "other");
  // The configuration spells the group in another way.
  await assert.rejects(
    catalog.retireTakenZips(
      { ...zips, publicationGroup: "COUNTY" },
      async () => {},
    ),
    /location/i,
  );
  assert.equal(await n.left(), 600);
  // The settings change after the first page.
  let checks = 0;
  const stopped = catalog.retireTakenZips(zips, async () => {
    if (++checks === 2) throw Error("not the owner any more");
  });
  await assert.rejects(stopped, /not the owner any more/);
  const kept = await n.left();
  assert.ok(kept >= 100 && kept <= 102, String(kept));
  assert.equal(catalog.hasTakenZips(), true);

  await catalog.retireTakenZips(zips, async () => {});
  assert.equal(await n.left(), 1);
  assert.equal(catalog.hasTakenZips(), false);
  assert.deepEqual(
    inThread.filter((method) => /Zips|Page/.test(method)),
    [
      "gatherZips",
      "gatherZips",
      "retireTakenPage",
      "retireTakenPage",
      "retireTakenPage",
    ],
  );
});

test("the main thread can tell apart why the ZIPs of a build could not be gathered", async (t) => {
  const { gather, zipOf } = await publication(t, 2);
  const refused = async (input: Partial<GatherInput>, check: RegExp) => {
    const error = await gather(input).then(
      () => assert.fail("gathered"),
      (e: Error) => e,
    );
    assert.match(error.message, check);
    return error;
  };
  await writeFile(zipOf(0), "bad 1");
  const damaged = await refused({}, /Damaged ZIP/);
  assert.ok(damaged instanceof ArtifactIntegrityError);

  await unlink(zipOf(0));
  assert.ok((await refused({}, /Missing/)) instanceof MissingArtifact);
  const changed = await refused({ mode: "changes" }, /Missing changed ZIP/);
  assert.ok(changed instanceof Blocked);
});

test("an adopted ZIP with a newer version on Atlas is not gathered", async (t) => {
  const { catalog, works, loan, gatherWith, work, zipOf, listed } =
    await publication(t, 1);
  const { snapshotHash } = await catalog.computeSnapshotSummary();
  await catalog.recoverPublishedFromEffective({
    cid: "cid",
    pr: "pr",
    snapshotHash,
    configCommit: COMMIT_A,
    slotCount: 1,
    publishedAt: 1000,
  });
  const { slotId } = works[0];
  const next = (await SharedPublisherCatalog.open(work, {
    newer: { [loan]: slotId },
  }))!;
  t.after(() => next.close());
  assert.equal((await gatherWith(next)).added, 1);
  assert.deepEqual(await listed(), [[slotId + ".zip", zipOf(0)]]);
});

test(
  "a list that does not fit on the disk leaves nothing behind",
  { skip: !existsSync("/dev/full") },
  async (t) => {
    const { gather, work } = await publication(t, 1);
    const list = join(work, "full.tsv");
    await symlink("/dev/full", list);
    await assert.rejects(gather({ list }), /ENOSPC/);
    await assert.rejects(lstat(list), /ENOENT/);
  },
);
