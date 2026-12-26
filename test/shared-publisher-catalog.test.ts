import assert from "node:assert/strict";
import { mkdtemp, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setImmediate as yieldImmediate } from "node:timers/promises";
import { DatabaseSync, StatementSync } from "node:sqlite";
import { test } from "node:test";
import { Blocked } from "../src/mortgage-publish.ts";
import {
  catalogDbPath,
  SharedPublisherCatalog,
  type CatalogWork,
} from "../src/shared-publisher-catalog.ts";

const COMMIT_A = "a".repeat(40);
const COMMIT_B = "b".repeat(40);
const SHA_BASE = "0".repeat(56);

function makeSyntheticWork(
  index: number,
  configCommit: string,
  version: number,
): CatalogWork {
  const padded = String(index).padStart(8, "0");
  const ver = String(version).padStart(2, "0");
  const slotId = `o-${padded}${SHA_BASE}`;
  const workId = `t-${ver}${padded}${SHA_BASE.slice(2)}`;
  const archiveSha = `${ver}${padded}${SHA_BASE.slice(2)}`;
  const inputArchiveId = `a-${ver}${padded}${SHA_BASE.slice(2)}`;
  return {
    county: {
      state: "FL",
      county: "duval",
      scriptCounty: "duval",
      fips: "12031",
    },
    publicationGroup: "County",
    configCommit,
    archive: {
      kind: "storage",
      location: `artifacts/12031/transforms/${configCommit}/parcels/property/county/${workId}.zip`,
      sha256: archiveSha,
      bytes: 4096 + (index % 512),
    },
    producer: {
      datasetId: "parcels",
      transformId: "property",
      scriptPath: "states/FL/duval/transforms/property/handler.js",
      scriptSha256: "c".repeat(64),
    },
    lineage: {
      inputArchiveId,
      inputKind: "assembled",
      assembler: "by_parcel",
      runId: `asm-run-${version}`,
      recordKey: `FL-12031-${padded}`,
    },
    cliVersion: "2.11.0-scale",
    workId,
    slotId,
    recordedAt: 1700000000000 + index,
  };
}

async function measureEventLoopTicks<T>(fn: () => Promise<T>) {
  let ticks = 0;
  let active = true;
  const schedule = () => {
    if (!active) return;
    setImmediate(() => {
      if (!active) return;
      ticks++;
      schedule();
    });
  };
  schedule();
  try {
    const result = await fn();
    return { result, ticks };
  } finally {
    active = false;
  }
}

test(
  "handles county-scale synthetic workload with linear per-page ingest, bounded retention listing, non-blocking chunked ops, and zero orphaned works",
  { timeout: 30000 },
  async (t) => {
    const work = await mkdtemp(join(tmpdir(), "shared-pub-scale-"));
    t.after(() => rm(work, { recursive: true, force: true }));

    const TOTAL = 25000;
    const PAGE = 50;
    const catalog = (await SharedPublisherCatalog.open(work))!;
    t.after(() => catalog.close());

    await catalog.saveLegacyAdoption({ adoption: { checked: true } });
    await catalog.switchPin(COMMIT_A);

    const pageCpuMs: number[] = [];
    for (let offset = 0; offset < TOTAL; offset += PAGE) {
      const items = Array.from({ length: PAGE }, (_, i) => ({
        idx: offset + i,
        slot: makeSyntheticWork(offset + i, COMMIT_A, 1),
      }));
      const cpu0 = process.cpuUsage();
      const res = await catalog.ingestPage({
        pageOffset: offset,
        pageLength: PAGE,
        items,
      });
      const cpu = process.cpuUsage(cpu0);
      pageCpuMs.push((cpu.user + cpu.system) / 1000);
      assert.equal(res.nextCursor, offset + PAGE);
      assert.equal(res.ingestedWorks, offset + PAGE);
      assert.equal(res.activeSlots, offset + PAGE);
    }

    // Re-ingesting an already-ingested page is strictly idempotent.
    const replay = await catalog.ingestPage({
      pageOffset: 0,
      pageLength: PAGE,
      items: Array.from({ length: PAGE }, (_, i) => ({
        idx: i,
        slot: makeSyntheticWork(i, COMMIT_A, 1),
      })),
    });
    assert.equal(replay.nextCursor, TOTAL);
    assert.equal(replay.ingestedWorks, TOTAL);
    assert.equal(replay.activeSlots, TOTAL);

    // No monolithic catalog.json; per-page ingest stays linear (synchronous CPU time
    // avoids OS descheduling noise under parallel test load).
    assert.equal(
      await stat(join(work, "catalog.json")).catch(() => null),
      null,
    );
    const avgLast50CpuMs = pageCpuMs.slice(-50).reduce((a, b) => a + b, 0) / 50;
    assert.ok(
      avgLast50CpuMs < 25,
      `expected bounded per-page ingest CPU (<25ms), got ${avgLast50CpuMs.toFixed(2)}ms`,
    );

    // Streaming snapshot summary yields to the event loop across 25,000 slots.
    const { result: summaryA, ticks: hashTicks } = await measureEventLoopTicks(
      () => catalog.computeSnapshotSummary(),
    );
    assert.equal(summaryA.slotCount, TOTAL);
    assert.equal(summaryA.changedCount, TOTAL);
    assert.equal(summaryA.totalRecords, TOTAL);
    assert.ok(hashTicks > 0, "expected event loop yields during snapshot hash");

    // Bounded listRetainedWorks at offset 0 and near tail (offset 24950).
    const tList0 = performance.now();
    const firstPage = catalog.listRetainedWorks(0, 50);
    const lastPage = catalog.listRetainedWorks(TOTAL - 50, 50);
    const listMs = performance.now() - tList0;
    assert.equal(firstPage.total, TOTAL);
    assert.equal(firstPage.items.length, 50);
    assert.equal(firstPage.nextOffset, 50);
    assert.deepEqual(firstPage.items[0].states, ["staged"]);
    assert.equal(lastPage.total, TOTAL);
    assert.equal(lastPage.items.length, 50);
    assert.equal(lastPage.nextOffset, null);
    assert.ok(
      lastPage.items[0].workId > firstPage.items[49].workId,
      "expected sorted workIds across pages",
    );
    assert.ok(
      listMs < 500,
      `expected bounded listRetainedWorks (<500ms for 2 pages), got ${listMs.toFixed(1)}ms`,
    );

    // Propose PR #1 (25,000 slots), then repin A -> B while PR #1 stays open.
    await catalog.recordAttemptFromEffective(
      {
        cid: "bagucid-a-25000",
        snapshotHash: summaryA.snapshotHash,
        configCommit: COMMIT_A,
        slotCount: TOTAL,
        changedCount: TOTAL,
      },
      1000,
    );
    const pending1 = await catalog.commitAttemptToPending(
      "bagucid-a-25000",
      "https://github.com/elephant-xyz/atlas/pull/1",
      1000,
    );
    assert.equal(pending1.slotCount, TOTAL);

    // switchPin clears 25,000 staged slots in chunks without blocking event loop, preserving all 25,000 open pending slots.
    const { result: metaB, ticks: switchTicks } = await measureEventLoopTicks(
      () => catalog.switchPin(COMMIT_B),
    );
    assert.equal(metaB.activePin, COMMIT_B);
    assert.equal(metaB.pinCursor, 0);
    assert.equal(metaB.activeSlots, TOTAL);
    assert.ok(switchTicks > 0, "expected event loop yields during switchPin");

    // Replace 500 slots on pin B while 24,500 remain only in open pending PR #1.
    const REPLACED = 500;
    for (let offset = 0; offset < REPLACED; offset += PAGE) {
      const items = Array.from({ length: PAGE }, (_, i) => ({
        idx: offset + i,
        slot: makeSyntheticWork(offset + i, COMMIT_B, 2),
      }));
      await catalog.ingestPage({ pageOffset: offset, pageLength: PAGE, items });
    }

    const summaryB = await catalog.computeSnapshotSummary();
    assert.equal(summaryB.slotCount, TOTAL);
    assert.notEqual(summaryB.snapshotHash, summaryA.snapshotHash);

    // Commit updated PR #1 -> the 500 superseded works from pin A are pruned (total retained works returns to 25,000).
    await catalog.recordAttemptFromEffective(
      {
        cid: "bagucid-b-25000",
        snapshotHash: summaryB.snapshotHash,
        configCommit: COMMIT_B,
        slotCount: TOTAL,
        changedCount: TOTAL,
      },
      2000,
    );
    await catalog.commitAttemptToPending(
      "bagucid-b-25000",
      "https://github.com/elephant-xyz/atlas/pull/1",
      2000,
    );
    assert.equal(catalog.listRetainedWorks(0, 1).total, TOTAL);

    // Promote PR #1 to published -> 25,000 published slots, zero orphaned works.
    const promoted = await catalog.promotePendingToPublished(3000);
    assert.equal(promoted.publishedSlots, TOTAL);
    assert.equal(promoted.last?.cid, "bagucid-b-25000");
    assert.equal(catalog.listRetainedWorks(0, 1).total, TOTAL);
  },
);

test("counting the changes of a large group lets other work run", async (t) => {
  const work = await mkdtemp(join(tmpdir(), "shared-pub-count-"));
  t.after(() => rm(work, { recursive: true, force: true }));
  const catalog = (await SharedPublisherCatalog.open(work))!;
  t.after(() => catalog.close());
  // Every third slot and adopted ZIP is published as it is.
  catalog["db"].exec(`
    WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 3000)
    INSERT INTO works SELECT 'w' || i, 'x', 1, '{}' FROM n;
    INSERT INTO slots (slot_id, published_work_id, staged_work_id)
      SELECT 's' || work_id, iif(rowid % 3, NULL, work_id), work_id FROM works;
    INSERT INTO legacy_records SELECT work_id, 'x', 1, rowid % 3 = 0, 0 FROM works;`);
  const count = catalog.changedInputs();
  let turns = 0;
  for (let done = false; !done; turns++)
    done = await Promise.race([
      count.then(() => true),
      new Promise<boolean>((next) => setImmediate(next, false)),
    ]);
  assert.equal(await count, 4000);
  assert.ok(turns > 9, `${turns} turns`);
});

test("every catalog commit is synced to disk, since Restate remembers how far it got", async (t) => {
  const work = await mkdtemp(join(tmpdir(), "shared-pub-durable-"));
  t.after(() => rm(work, { recursive: true, force: true }));
  for (let i = 0; i < 2; i++) {
    const catalog = (await SharedPublisherCatalog.open(work))!;
    const db = catalog["db"];
    assert.equal(db.prepare("PRAGMA synchronous").get()!.synchronous, 2);
    assert.equal(db.prepare("PRAGMA fullfsync").get()!.fullfsync, 1);
    await catalog.close();
  }
});

test("recovers interrupted multi-chunk catalog operations on reopen and rejects reset catalogs against Restate progress", async (t) => {
  const work = await mkdtemp(join(tmpdir(), "shared-pub-crash-"));
  t.after(() => rm(work, { recursive: true, force: true }));

  const cat1 = (await SharedPublisherCatalog.open(work))!;
  await cat1.saveLegacyAdoption({ adoption: { checked: true } });
  await cat1.switchPin(COMMIT_A);
  await cat1.ingestPage({
    pageOffset: 0,
    pageLength: 4,
    items: Array.from({ length: 4 }, (_, i) => ({
      idx: i,
      slot: makeSyntheticWork(i, COMMIT_A, 1),
    })),
  });
  const summary = await cat1.computeSnapshotSummary();
  await cat1.recordAttemptFromEffective(
    {
      cid: "bagucid-crash",
      snapshotHash: summary.snapshotHash,
      configCommit: COMMIT_A,
      slotCount: 4,
      changedCount: 4,
    },
    1000,
  );
  await cat1.commitAttemptToPending(
    "bagucid-crash",
    "https://github.com/elephant-xyz/atlas/pull/1",
    1000,
  );
  await cat1.close();

  // Simulate crash mid-way through switch-pin (2 of 4 staged slots cleared, op_json still pending).
  const raw = new DatabaseSync(catalogDbPath(work));
  raw.exec(`
    UPDATE slots SET staged_work_id = NULL WHERE slot_id IN (SELECT slot_id FROM slots LIMIT 2);
    UPDATE meta SET op_json = '${JSON.stringify({ kind: "switch-pin", targetPin: COMMIT_B })}' WHERE id = 1;
  `);
  raw.close();

  const cat2 = (await SharedPublisherCatalog.open(work, {
    expected: {
      legacyChecked: true,
      activePin: COMMIT_A,
      pinCursor: 4,
      ingestedWorks: 4,
      hasPending: true,
    },
  }))!;
  const meta2 = cat2.readMeta();
  assert.equal(meta2.activePin, COMMIT_B);
  assert.equal(meta2.pinCursor, 0);
  assert.equal(meta2.activeSlots, 4);
  assert.equal(meta2.pending?.cid, "bagucid-crash");
  const retained = cat2.listRetainedWorks(0, 10);
  assert.equal(retained.total, 4);
  for (const item of retained.items) assert.deepEqual(item.states, ["pending"]);
  await cat2.close();

  // Replacing catalog with a fresh empty DB while Restate expects prior progress is rejected.
  const freshDir = await mkdtemp(join(tmpdir(), "shared-pub-fresh-"));
  t.after(() => rm(freshDir, { recursive: true, force: true }));
  const emptyCat = (await SharedPublisherCatalog.open(freshDir))!;
  await emptyCat.close();
  await assert.rejects(
    () =>
      SharedPublisherCatalog.open(freshDir, {
        createIfMissing: false,
        expected: {
          legacyChecked: true,
          activePin: COMMIT_A,
          pinCursor: 4,
          ingestedWorks: 4,
        },
      }),
    /behind Restate|missing|stale/i,
  );

  // Crash during first create (0-byte file, zero prior Restate progress) self-heals cleanly.
  const initCrashDir = await mkdtemp(join(tmpdir(), "shared-pub-init-crash-"));
  t.after(() => rm(initCrashDir, { recursive: true, force: true }));
  await writeFile(catalogDbPath(initCrashDir), "");
  const healed = (await SharedPublisherCatalog.open(initCrashDir))!;
  assert.equal(healed.readMeta().pinCursor, 0);
  await healed.close();

  // Recovery of promote-attempt after attempts were already cleared does not zero legacy flags.
  const legacyDir = await mkdtemp(join(tmpdir(), "shared-pub-leg-rec-"));
  t.after(() => rm(legacyDir, { recursive: true, force: true }));
  const lcat = (await SharedPublisherCatalog.open(legacyDir))!;
  await lcat.saveLegacyAdoption({
    adoption: { checked: true },
    legacyRecords: { "a.zip": { sha256: "f".repeat(64), bytes: 10 } },
    publishedLegacyNames: ["a.zip"],
    cids: ["bagu-leg-1"],
  });
  await lcat.close();
  const lraw = new DatabaseSync(catalogDbPath(legacyDir));
  lraw.exec(
    `UPDATE meta SET op_json = '${JSON.stringify({
      kind: "promote-attempt",
      phase: 3,
      cid: "bagu-already-cleared",
      publishedAt: 2000,
    })}' WHERE id = 1;`,
  );
  lraw.close();
  const lcat2 = (await SharedPublisherCatalog.open(legacyDir))!;
  const lsum = await lcat2.computeSnapshotSummary();
  assert.equal(lsum.totalRecords, 1);
  assert.equal(lsum.changedCount, 0);
  await lcat2.close();
});

test("a CAR rebuild reads only changes since the confirmed publication, including still pending work", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "catalog-base-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const catalog = (await SharedPublisherCatalog.open(dir))!;
  t.after(() => catalog.close());
  await catalog.saveLegacyAdoption({ adoption: { checked: true } });
  await catalog.switchPin(COMMIT_A);
  const add = (idx: number, id: number, version: number) =>
    catalog.ingestPage({
      pageOffset: idx,
      pageLength: 1,
      items: [{ idx, slot: makeSyntheticWork(id, COMMIT_A, version) }],
    });
  await add(0, 1, 1);
  await add(1, 2, 1);
  const published = await catalog.computeSnapshotSummary();
  await catalog.recoverPublishedFromEffective({
    cid: "base",
    slotCount: 2,
    snapshotHash: published.snapshotHash,
    publishedAt: 1,
  });
  await add(2, 2, 2);
  await catalog.recordAttemptFromEffective(
    {
      cid: "pending",
      slotCount: 2,
      changedCount: 1,
      snapshotHash: (await catalog.computeSnapshotSummary()).snapshotHash,
    },
    2,
  );
  await catalog.commitAttemptToPending("pending", "pr", 2);
  await catalog.switchPin(COMMIT_B);
  await catalog.ingestPage({
    pageOffset: 0,
    pageLength: 1,
    items: [{ idx: 0, slot: makeSyntheticWork(3, COMMIT_B, 1) }],
  });
  const changed: string[] = [];
  await catalog.forEachSlot(async (_, entry) => {
    changed.push(entry.workId);
  }, "changes");
  assert.deepEqual(changed, [
    makeSyntheticWork(2, COMMIT_A, 2).workId,
    makeSyntheticWork(3, COMMIT_B, 1).workId,
  ]);
});

async function seedCatalog(catalog: SharedPublisherCatalog, count: number) {
  const legacyRecords: Record<string, { sha256: string; bytes: number }> = {};
  for (let i = 0; i < count; i++) {
    legacyRecords[`run-${String(i).padStart(2, "0")}.zip`] = {
      sha256: "a".repeat(64),
      bytes: 100 + i,
    };
  }
  await catalog.saveLegacyAdoption({
    adoption: { checked: true },
    legacyRecords,
  });
  await catalog.switchPin(COMMIT_A);
  await catalog.ingestPage({
    pageOffset: 0,
    pageLength: count,
    items: Array.from({ length: count }, (_, i) => ({
      idx: i,
      slot: makeSyntheticWork(i, COMMIT_A, 1),
    })),
  });
}

test("the count of new outputs looks up each version in the record list, not the list for each", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "catalog-lookup-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const catalog = (await SharedPublisherCatalog.open(dir))!;
  t.after(() => catalog.close());
  const count = 20_000;
  await seedCatalog(catalog, count);
  catalog.carBuilds("scope");
  await catalog.commitNewestCar(
    { cid: "newest", records: count, atlasCid: null },
    { snapshotHash: "hash", slotCount: count, changedCount: count },
    1000,
  );
  // All published, and none noted as contained.
  catalog["db"].exec(`
    UPDATE slots SET published_work_id = staged_work_id, staged_work_id = NULL;
    DELETE FROM car_inputs WHERE id NOT LIKE 'legacy/%'`);
  const start = performance.now();
  assert.equal(await catalog.changedInputs(), count);
  // Milliseconds, or half a minute if every row reads the whole list.
  assert.ok(performance.now() - start < 5000);
});

test("forEachSlot and forEachLegacyRecord support bounded concurrency with deterministic error handling and drained in-flight work", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "catalog-bounded-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const catalog = (await SharedPublisherCatalog.open(dir))!;
  t.after(() => catalog.close());

  await seedCatalog(catalog, 12);

  // 1. Bounded parallelism on forEachSlot: reaches limit 4, never exceeds 4, visits all 12.
  let active = 0;
  let peak = 0;
  const seenSlots = new Set<string>();
  const wave = Promise.withResolvers<void>();
  await catalog.forEachSlot(
    async (slotId) => {
      active++;
      peak = Math.max(peak, active);
      if (peak === 4) wave.resolve();
      await wave.promise;
      seenSlots.add(slotId);
      active--;
    },
    "effective",
    4,
  );
  assert.equal(peak, 4);
  assert.equal(seenSlots.size, 12);

  // 2. Deterministic error handling on forEachSlot: slot 3 fails first, slot 1 fails slower -> reports slot 1, drains in-flight, does not start later items.
  const startedSlots: number[] = [];
  let inFlight = 0;
  const slot1Gate = Promise.withResolvers<void>();
  const slot3Gate = Promise.withResolvers<void>();
  await assert.rejects(
    catalog.forEachSlot(
      async (slotId) => {
        const idx = Number(slotId.slice(2, 10));
        startedSlots.push(idx);
        inFlight++;
        try {
          if (idx === 1) {
            await slot1Gate.promise;
            throw new Error("slot-1-error");
          }
          if (idx === 3) {
            slot3Gate.resolve();
            throw new Error("slot-3-error");
          }
          await slot3Gate.promise;
          slot1Gate.resolve();
        } finally {
          inFlight--;
        }
      },
      "effective",
      4,
    ),
    /slot-1-error/,
  );
  assert.equal(
    inFlight,
    0,
    "all in-flight callbacks must settle before reject",
  );
  assert.ok(
    startedSlots.length <= 4,
    `expected no new items started after failure, started ${startedSlots.length}`,
  );

  // 3. forEachLegacyRecord forwards bounded concurrency to the same worker pool.
  let legacyActive = 0;
  let legacyPeak = 0;
  const seenLegacy = new Set<string>();
  const legacyWave = Promise.withResolvers<void>();
  await catalog.forEachLegacyRecord(
    async (name) => {
      legacyActive++;
      legacyPeak = Math.max(legacyPeak, legacyActive);
      if (legacyPeak === 4) legacyWave.resolve();
      await legacyWave.promise;
      seenLegacy.add(name);
      legacyActive--;
    },
    "effective",
    4,
  );
  assert.equal(legacyPeak, 4);
  assert.equal(seenLegacy.size, 12);
});

test("retireTakenZips and retireReplaced support bounded concurrency without marking failed chunks done", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "catalog-retire-bounded-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const catalog = (await SharedPublisherCatalog.open(dir))!;
  t.after(() => catalog.close());

  await seedCatalog(catalog, 4);
  const {
    snapshotHash,
    totalRecords: slotCount,
    changedCount,
  } = await catalog.computeSnapshotSummary();
  catalog.carBuilds("scope");
  await catalog.commitNewestCar(
    { cid: "newest-1", records: 8, atlasCid: null },
    { snapshotHash, configCommit: COMMIT_A, slotCount, changedCount },
    1000,
  );

  // Failure during concurrent retirement leaves hasTakenZips() true.
  await assert.rejects(
    catalog.retireTakenZips(
      async () => {
        throw Error("boom");
      },
      async () => {},
      4,
    ),
    /boom/,
  );
  assert.equal(catalog.hasTakenZips(), true);

  // Bounded concurrency reaches 4 and marks all 8 entries retired once complete.
  let active = 0;
  let peak = 0;
  let retired = 0;
  const track = async () => {
    active++;
    peak = Math.max(peak, active);
    await Promise.resolve();
    retired++;
    active--;
  };
  await catalog.retireTakenZips(track, track, 4);
  assert.equal(peak, 4);
  assert.equal(retired, 8);
  assert.equal(catalog.hasTakenZips(), false);

  // Also verify retireReplaced bounds concurrency, drains on failure, and keeps failed chunks queued.
  const dir2 = await mkdtemp(join(tmpdir(), "catalog-retire-replaced-"));
  t.after(() => rm(dir2, { recursive: true, force: true }));
  const cat2 = (await SharedPublisherCatalog.open(dir2))!;
  t.after(() => cat2.close());
  await cat2.saveLegacyAdoption({ adoption: { checked: true } });
  for (const [commit, ver] of [
    [COMMIT_A, 1],
    [COMMIT_B, 2],
  ] as const) {
    await cat2.switchPin(commit);
    await cat2.ingestPage({
      pageOffset: 0,
      pageLength: 6,
      items: Array.from({ length: 6 }, (_, i) => ({
        idx: i,
        slot: makeSyntheticWork(i, commit, ver),
      })),
    });
    const s = await cat2.computeSnapshotSummary();
    if (ver === 2)
      await cat2.carBuilds("scope").record("cid-v2", s.snapshotHash, true);
    await cat2.recoverPublishedFromEffective({
      cid: `cid-v${ver}`,
      pr: `pr/${ver}`,
      snapshotHash: s.snapshotHash,
      configCommit: commit,
      slotCount: 6,
      publishedAt: ver * 1000,
    });
  }

  // A malformed replacement row fails before starting deletions, leaving nothing in flight.
  const corruptDb = cat2["db"];
  const origJson = corruptDb
    .prepare(
      "SELECT work_id, record_json FROM replaced_works ORDER BY work_id LIMIT 1 OFFSET 1",
    )
    .get() as { work_id: string; record_json: string };
  corruptDb
    .prepare("UPDATE replaced_works SET record_json = ? WHERE work_id = ?")
    .run("{not-json", origJson.work_id);
  retired = 0;
  await assert.rejects(cat2.retireReplaced("cid-v2", track, 3));
  assert.equal(retired, 0);
  corruptDb
    .prepare("UPDATE replaced_works SET record_json = ? WHERE work_id = ?")
    .run(origJson.record_json, origJson.work_id);

  // Synchronous throw on a sibling drains already-started deletions before rejecting.
  let inFlight = 0;
  let callIndex = 0;
  await assert.rejects(
    cat2.retireReplaced(
      "cid-v2",
      () => {
        if (++callIndex === 2) throw Error("boom-replaced");
        inFlight++;
        return yieldImmediate().then(() => {
          inFlight--;
        });
      },
      3,
    ),
    /boom-replaced/,
  );
  assert.equal(inFlight, 0);

  peak = 0;
  await cat2.retireReplaced("cid-v2", track, 3);
  assert.equal(peak, 3);
  assert.equal(retired, 6);
  await cat2.retireReplaced(
    "cid-v2",
    async () => assert.fail("already retired"),
    3,
  );
});

test("a walk over the catalog reads outside the main thread, and only the first CARs list what they replaced", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "catalog-aside-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const catalog = (await SharedPublisherCatalog.open(dir))!;
  t.after(() => catalog.close());
  const ingest = async (commit: string, version: number, count: number) => {
    await catalog.switchPin(commit);
    await catalog.ingestPage({
      pageOffset: 0,
      pageLength: count,
      items: Array.from({ length: count }, (_, i) => ({
        idx: i,
        slot: makeSyntheticWork(i, commit, version),
      })),
    });
  };
  await ingest(COMMIT_A, 1, 8);
  const first = await catalog.computeSnapshotSummary();
  await catalog.recoverPublishedFromEffective({
    cid: "cid-1",
    snapshotHash: first.snapshotHash,
    slotCount: 8,
    publishedAt: 1000,
  });
  await ingest(COMMIT_B, 2, 3);

  const { all } = StatementSync.prototype;
  const onMain: string[] = [];
  const spy = t.mock.method(
    StatementSync.prototype,
    "all",
    function (this: StatementSync, ...params: unknown[]) {
      if (/ LIMIT /.test(this.sourceSQL)) onMain.push(this.sourceSQL);
      return Reflect.apply(all, this, params);
    },
  );
  const walk = async () => {
    const changed: string[] = [];
    await catalog.forEachSlot(async (_, { workId }) => {
      changed.push(workId);
    }, "changes");
    const { slotCount, changedCount } = await catalog.computeSnapshotSummary();
    return [
      changed.length,
      await catalog.changedInputs(),
      changedCount,
      slotCount,
    ];
  };
  assert.deepEqual(await walk(), [3, 3, 3, 8]);
  assert.deepEqual(onMain, []);
  spy.mock.restore();

  // One page can search a whole catalog for the few records that changed.
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const slow = walk();
  t.mock.timers.tick(120_000);
  assert.deepEqual(await slow, [3, 3, 3, 8]);
  t.mock.timers.reset();

  const replaced = (cid: string) =>
    catalog["db"]
      .prepare("SELECT COUNT(*) AS c FROM replaced_works WHERE cid = ?")
      .get(cid)!.c;
  const { snapshotHash } = await catalog.computeSnapshotSummary();
  await catalog.carBuilds("scope").record("cid-2", snapshotHash, true);
  assert.equal(replaced("cid-2"), 3);
  await catalog.commitNewestCar(
    { cid: "cid-2", records: 8, atlasCid: null },
    { snapshotHash, slotCount: 8, changedCount: 3 },
    2000,
  );
  assert.deepEqual(await walk(), [0, 0, 3, 8]);
  // From now on the CAR lists what may go, so finding this is wasted time.
  await catalog.carBuilds("scope").record("cid-3", "hash-3", true);
  assert.equal(replaced("cid-3"), 0);
});

test("a catalog writes, syncs and moves its log into the file outside the main thread", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "catalog-writer-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const catalog = (await SharedPublisherCatalog.open(dir))!;
  const builds = catalog.carBuilds("scope");
  const { run } = StatementSync.prototype;
  const { exec } = DatabaseSync.prototype;
  const onMain: string[] = [];
  t.mock.method(
    StatementSync.prototype,
    "run",
    function (this: StatementSync, ...params: unknown[]) {
      onMain.push(this.sourceSQL);
      return Reflect.apply(run, this, params);
    },
  );
  t.mock.method(
    DatabaseSync.prototype,
    "exec",
    function (this: DatabaseSync, sql: string) {
      if (sql !== "PRAGMA fullfsync = ON;") onMain.push(sql);
      return Reflect.apply(exec, this, [sql]);
    },
  );
  const propose = async (cid: string) => {
    const { snapshotHash, totalRecords, changedCount } =
      await catalog.computeSnapshotSummary();
    await builds.record(cid, snapshotHash, true);
    await catalog.recordAttemptFromEffective(
      { cid, snapshotHash, slotCount: totalRecords, changedCount },
      1000,
    );
    await catalog.commitAttemptToPending(cid, "pr-" + cid, 2000);
  };

  await seedCatalog(catalog, 6);
  await propose("cid-1");
  await catalog.updatePendingFromEffective("hash", 12, 12);
  const { last } = await catalog.promotePendingToPublished(3000);
  await builds.finish(last!);
  await catalog.retireReplaced("cid-1", async () => {});
  await propose("cid-2");
  await catalog.clearPending();
  await catalog.commitNewestCar(
    { cid: "cid-3", records: 12, atlasCid: null },
    { snapshotHash: "hash", slotCount: 12, changedCount: 0 },
    4000,
  );
  await catalog.startUpload("cid-3");
  assert.equal(catalog.newestCar()!.uploadStarted, 1);
  await catalog.insertCid("cid-3");
  assert.equal(catalog.hasCid("cid-3"), true);
  await catalog.promoteAttemptToPublished("cid-3", 5000);
  await catalog.retireTakenZips(
    async () => {},
    async () => {},
  );
  assert.equal(catalog.hasTakenZips(), false);
  // Closing last moves the log into the file: not the main thread, also if
  // only a reader is left.
  const reader = (await SharedPublisherCatalog.open(dir, {
    createIfMissing: false,
  }))!;
  const { worker } = catalog["thread"]!;
  const post = t.mock.method(worker, "postMessage", (message: unknown) => {
    assert.equal(catalog["db"].isOpen, false);
    post.mock.restore();
    worker.postMessage(message);
  });
  await catalog.close();
  assert.equal(post.mock.callCount(), 1);
  assert.deepEqual(onMain, []);
  const log = catalogDbPath(dir) + "-wal";
  const { size } = await stat(log);
  await reader.close();
  assert.equal((await stat(log)).size, size);
  await (await SharedPublisherCatalog.open(dir))!.close();
  await assert.rejects(stat(log), { code: "ENOENT" });
});

test("the main thread learns why its catalog thread refused a write, and a stopped one leaves the operation to the next open", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "catalog-stopped-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const catalog = (await SharedPublisherCatalog.open(dir))!;
  await seedCatalog(catalog, 6000);
  const page = { pageOffset: 6001, pageLength: 0, items: [] };
  await assert.rejects(catalog.ingestPage(page), (e) => {
    assert.ok(e instanceof Blocked, String(e));
    return /cursor 6000 is behind/.test(e.message);
  });
  catalog["db"].exec(
    "CREATE TRIGGER no_cids BEFORE INSERT ON cids BEGIN SELECT RAISE(ABORT, 'no cids'); END",
  );
  await assert.rejects(catalog.insertCid((() => {}) as never), {
    name: "DataCloneError",
  });
  await assert.rejects(catalog.insertCid("cid"), (e) => {
    assert.ok(!(e instanceof Blocked));
    return /no cids/.test((e as Error).message);
  });

  // Interrupted after its first chunk.
  catalog["db"].exec(
    `CREATE TRIGGER stop BEFORE UPDATE ON slots
     WHEN (SELECT COUNT(*) FROM slots) < 3000
     BEGIN SELECT RAISE(ABORT, 'stop'); END`,
  );
  await assert.rejects(catalog.switchPin(COMMIT_B), /stop/);
  assert.ok(catalog["rawMeta"]().op_json);
  assert.equal(catalog["count"]("SELECT COUNT(*) AS c FROM slots"), 4000);

  // The thread waits for this lock until it is stopped.
  const lock = new DatabaseSync(catalogDbPath(dir));
  lock.exec("DROP TRIGGER stop; BEGIN IMMEDIATE");
  const write = catalog.insertCid("cid");
  await assert.rejects(catalog.insertCid("cid"), /still writing/);
  const stopped = catalog["thread"]!.worker.terminate();
  lock.exec("COMMIT");
  lock.close();
  await assert.rejects(write, /catalog thread stopped/);
  await stopped;
  await assert.rejects(catalog.insertCid("cid"), /catalog thread stopped/);
  await catalog.close();

  const next = (await SharedPublisherCatalog.open(dir))!;
  assert.equal(next.readMeta().activePin, COMMIT_B);
  assert.equal(next.readMeta().activeSlots, 0);

  // The thread opens the catalog itself, and may find it unusable.
  await next.close();
  const last = (await SharedPublisherCatalog.open(dir))!;
  last["db"].exec("UPDATE meta SET schema_version = 99");
  await assert.rejects(last.clearPending(), (e) => e instanceof Blocked);
  last["db"].exec("UPDATE meta SET schema_version = 1");
  await last.clearPending();
  await last.close();
});

test("the next catalog takes over the thread of a closed one, which cannot use it any more, and a stopped one is not handed on", async (t) => {
  const dirs: string[] = [];
  const write = async () => {
    const dir = await mkdtemp(join(tmpdir(), "catalog-reuse-"));
    dirs.push(dir);
    t.after(() => rm(dir, { recursive: true, force: true }));
    const catalog = (await SharedPublisherCatalog.open(dir))!;
    await catalog.insertCid(dir);
    return catalog;
  };
  const threadOf = (catalog: SharedPublisherCatalog) =>
    catalog["thread"]!.worker.threadId;
  // Each open catalog has a thread for itself, and two stay for later.
  const open = [await write(), await write(), await write()];
  const threads = open.map(threadOf);
  assert.equal(new Set(threads).size, 3);
  for (const catalog of open) await catalog.close();
  const next = [await write(), await write()];
  assert.deepEqual(
    next.map(threadOf).toSorted(),
    threads.slice(0, 2).toSorted(),
  );

  // Not into the catalog that has the thread now.
  await assert.rejects(open[0].insertCid("late"), /is closed/);
  assert.equal(next.filter((c) => c.hasCid("late")).length, 0);

  // One stops in use, one while it is idle.
  const [first, second] = next.map((c) => c["thread"]!.worker);
  await first.terminate();
  for (const catalog of next) await catalog.close();
  await second.terminate();
  const last = await write();
  assert.ok(!threads.includes(threadOf(last)));
  await last.close();
  for (const dir of dirs) {
    const catalog = (await SharedPublisherCatalog.open(dir))!;
    assert.equal(catalog.hasCid(dir), true);
    await catalog.close();
  }
});
