import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { eq } from "drizzle-orm";
import { createArtifactStore } from "../src/artifact-store.ts";
import {
  CATCH_UP_RUN,
  catchUpTarget,
  storeCatchUp,
  updateCatchUp,
} from "../src/catch-up.ts";
import { openCountyDb } from "../src/county-db.ts";
import { records, requests, steps } from "../src/county-schema.ts";
import { jobHere } from "../src/county-jobs.ts";
import { deleteInputs, releaseInput } from "../src/input-cleanup.ts";
import { sourceArchiveKey, sourceRecordKey } from "../src/input-state.ts";
import { watchSyncs } from "./shared-input-harness.ts";

const A = "a".repeat(40);
const B = "b".repeat(40);
const FIPS = "06067";

/** One parcel fetched under A, now listed under B, whose ZIP was cleaned up. */
async function fetchedParcel(t: TestContext) {
  const root = await mkdtemp(join(tmpdir(), "catch-up-"));
  const db = openCountyDb(root, FIPS);
  t.after(async () => {
    db.$client.close();
    await rm(root, { recursive: true, force: true });
  });
  const store = createArtifactStore({ provider: "filesystem", root });
  const zip = async (content: string) => {
    const path = join(root, "download.zip");
    await writeFile(path, content);
    return path;
  };
  const place = {
    fips: FIPS,
    configCommit: A,
    sourceId: "assessor",
    runId: "list-1",
    recordIndex: 7,
  };
  const archiveId = sourceArchiveKey(place);
  const { archive } = await store.putSourceArchive(place, await zip("first"));
  await store.deleteInputArchive(archive, archive.location);
  const row = '{"parcel":"001"}';
  db.insert(records)
    .values({
      ...place,
      ...archive,
      kind: "source",
      archiveId,
      configCommit: B,
      row,
      recordKey: sourceRecordKey({ sourceId: "assessor", row }),
      registeredAt: 1,
      cleanupPhase: "deleted",
      cleanupAttempt: 1,
      cleanupUpdatedAt: 5,
    })
    .run();
  const step = (transformId: string, status: "completed" | "pending") =>
    db
      .insert(steps)
      .values({
        archiveId,
        configCommit: B,
        consumerId: "transform:parcels:" + transformId,
        kind: "transform",
        datasetId: "parcels",
        transformId,
        status,
        attempts: status === "completed" ? 1 : 0,
        updatedAt: 5,
      })
      .run();
  const update = () =>
    db.transaction((tx) => updateCatchUp(tx, B, [archiveId]));
  const statuses = () =>
    Object.fromEntries(
      db
        .select()
        .from(steps)
        .all()
        .map((s) => [s.transformId, s.status]),
    );
  return { db, store, zip, archiveId, archive, row, step, update, statuses };
}

test("a record whose ZIP is gone is fetched again into the same record, for the step that needs it", async (t) => {
  const { db, store, zip, archiveId, archive, row, step, update, statuses } =
    await fetchedParcel(t);
  step("county", "completed");
  step("sales", "pending");

  update();
  update();

  const queued = db.select().from(requests).all();
  assert.equal(queued.length, 1);
  assert.equal(queued[0].archiveId, archiveId);
  assert.equal(queued[0].runId, CATCH_UP_RUN);
  assert.equal(queued[0].configCommit, B);
  assert.equal(queued[0].row, row);

  const target = catchUpTarget(db, FIPS, archiveId);
  const again = await store.putSourceArchive(target, await zip("second one"));
  assert.equal(again.archive.location, archive.location);
  db.transaction((tx) => storeCatchUp(tx, archiveId, again.archive, 9));

  const saved = db.select().from(records).all();
  assert.equal(saved.length, 1);
  assert.equal(saved[0].archiveId, archiveId);
  assert.equal(saved[0].sha256, again.archive.sha256);
  assert.equal(saved[0].bytes, "second one".length);
  assert.equal(saved[0].cleanupPhase, null);
  assert.equal(saved[0].cleanupAttempt, null);
  assert.deepEqual(statuses(), { county: "completed", sales: "ready" });
  assert.equal(db.$count(requests).sync(), 0);
});

test("a ZIP goes only under a sync that began after its release, and no two cleanups run at once", async (t) => {
  const { db, store, zip, archiveId, step, update } = await fetchedParcel(t);
  step("sales", "pending");
  update();
  const target = catchUpTarget(db, FIPS, archiveId);
  const { archive } = await store.putSourceArchive(target, await zip("second"));
  db.transaction((tx) => storeCatchUp(tx, archiveId, archive, 9));
  const phase = () => db.select().from(records).get()!.cleanupPhase;
  const cleanup = (verify = async () => {}) =>
    deleteInputs(
      { db, job: jobHere(() => db), fips: FIPS, artifacts: store, verify },
      [archiveId],
      1000,
      () => 20,
    );
  let syncs = 0;
  let duringSync = () => {};
  watchSyncs(
    t,
    () => {},
    () => {
      syncs++;
      duringSync();
    },
  );

  // Its last reader finishes while an earlier cleanup of the ZIP syncs.
  duringSync = () =>
    db.transaction((tx) => {
      tx.update(steps).set({ status: "completed" }).run();
      assert.ok(releaseInput(tx, archiveId, 10));
    });
  await cleanup();
  duringSync = () => {};
  assert.equal(phase(), "deleting");
  await store.verifyArchive(archive);

  const checking = Promise.withResolvers<void>();
  const go = Promise.withResolvers<void>();
  const first = cleanup(() => {
    checking.resolve();
    return go.promise;
  });
  await checking.promise;
  let deletedTwice = false;
  const second = cleanup(async () => {
    deletedTwice = true;
  });
  await new Promise((r) => setTimeout(r, 100));
  assert.equal(syncs, 2, "the second one waits");
  go.resolve();
  await Promise.all([first, second]);
  assert.equal(deletedTwice, false);
  assert.equal(syncs, 3);
  assert.equal(phase(), "deleted");
  await assert.rejects(store.verifyArchive(archive));

  // One that fails does not stop the next.
  t.mock.method(
    db.$client,
    "location",
    () => {
      throw Error("disk I/O error");
    },
    { times: 1 },
  );
  const failing = cleanup();
  const next = cleanup();
  await assert.rejects(failing, /disk I\/O error/);
  await next;
});

test("a record gets its own place next to the requests that are already open", async (t) => {
  const { db, archiveId, step, update } = await fetchedParcel(t);
  step("sales", "pending");
  const rowid = db.$client.prepare("SELECT rowid FROM records").get() as {
    rowid: number;
  };
  // The same number under another version must stay free too: a config change
  // brings the requests of several versions together.
  for (const [i, configCommit] of [A, B].entries())
    db.insert(requests)
      .values({
        sourceId: "assessor",
        configCommit,
        runId: CATCH_UP_RUN,
        recordIndex: rowid.rowid + i,
        recordKey: "other-" + i,
        row: "{}",
        archiveId: "other-" + i,
      })
      .run();

  update();

  const open = db.select().from(requests).all();
  assert.equal(open.length, 3);
  assert.ok(open.some((r) => r.archiveId === archiveId));
  assert.equal(new Set(open.map((r) => r.recordIndex)).size, 3);
});

test("a record nobody waits for is not fetched again", async (t) => {
  const { db, step, update } = await fetchedParcel(t);
  step("county", "completed");
  update();
  assert.equal(db.$count(requests).sync(), 0);

  step("sales", "pending");
  update();
  assert.equal(db.$count(requests).sync(), 1);
  db.delete(steps).where(eq(steps.transformId, "sales")).run();
  update();
  assert.equal(db.$count(requests).sync(), 0);
});

test("a ZIP that is still there is not fetched again", async (t) => {
  const { db, step, update } = await fetchedParcel(t);
  db.update(records).set({ cleanupPhase: null }).run();
  step("sales", "pending");
  update();
  assert.equal(db.$count(requests).sync(), 0);
});

test("a record waits until its old ZIP is really deleted", async (t) => {
  const { db, archiveId, archive, step, update } = await fetchedParcel(t);
  db.update(records).set({ cleanupPhase: "deleting" }).run();
  step("sales", "pending");
  update();
  assert.equal(db.$count(requests).sync(), 1);
  assert.throws(() => catchUpTarget(db, FIPS, archiveId), /not deleted yet/);
  assert.throws(
    () => db.transaction((tx) => storeCatchUp(tx, archiveId, archive, 9)),
    /not deleted yet/,
  );
});

test("a ZIP stored in another place is not taken for the record's own", async (t) => {
  const { db, archiveId, archive, step, update } = await fetchedParcel(t);
  step("sales", "pending");
  update();
  const elsewhere = { ...archive, location: archive.location + "x" };
  assert.throws(
    () => db.transaction((tx) => storeCatchUp(tx, archiveId, elsewhere, 9)),
    /another place/,
  );
  assert.equal(db.$count(requests).sync(), 1);
});
