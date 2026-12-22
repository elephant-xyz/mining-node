import assert from "node:assert/strict";
import { existsSync } from "node:fs";
import { rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { gt, sql } from "drizzle-orm";
import { readList } from "../src/cli-prepare.ts";
import { openCountyDb } from "../src/county-db.ts";
import type { CountyPlan } from "../src/county-plan.ts";
import {
  datasets,
  records,
  requests,
  sources,
  steps,
} from "../src/county-schema.ts";
import { sourceArchiveKey, sourceRecordKey } from "../src/input-state.ts";
import { paced } from "../src/mining-worker.ts";
import type { Cli } from "../src/mortgage-publish.ts";
import { services } from "../src/services.ts";
import type { SourceWorkerStatus } from "../src/source-worker.ts";
import {
  advanceSource,
  cliFlag,
  COMMIT_A,
  createRuntimeHarness,
  handleFakeFetch,
  openGate,
  pacing,
  pinalConfig,
  pinalPlan,
  setupSharedNode,
  sha256,
  tmpRoot,
  writeOwner,
  type HarnessHooks,
  type ServiceDef,
} from "./shared-input-harness.ts";

const FIPS = "04021";
const plan = pinalPlan();
const parcel = (id: string) => JSON.stringify({ parcel_id: id });
const csv = (...ids: string[]) => ["parcel_id", ...ids, ""].join("\n");

/** A node with one Pinal source, its database, and the rows the CLI fetched. */
async function pinal(
  t: TestContext,
  options: {
    ids?: string[];
    source?: Record<string, unknown>;
    hooks?: HarnessHooks;
    fetch?: (row: string, args: string[]) => ReturnType<Cli>;
    list?: (args: string[]) => ReturnType<Cli>;
  },
) {
  const root = await tmpRoot(t, "source-fetch-");
  const listPath = join(root, "parcels.csv");
  await writeFile(listPath, csv(...(options.ids ?? [])));
  const fetched: string[] = [];
  const cli: Cli = async (args) => {
    if (args[1] === "list") return options.list!(args);
    let row = "";
    const saved = await handleFakeFetch(args, (raw) => {
      row = raw;
      fetched.push((JSON.parse(raw) as { parcel_id: string }).parcel_id);
      return "zip:" + raw;
    });
    return (await options.fetch?.(row, args)) ?? saved;
  };
  const base = pinalConfig(listPath);
  const node = await setupSharedNode(
    root,
    "pinal",
    {
      ...base,
      retryMs: 1000,
      sources: { assessor: { ...base.sources.assessor, ...options.source } },
    },
    cli,
    options.hooks,
  );
  const db = openCountyDb(root, FIPS);
  t.after(() => db.$client.close());
  return {
    ...node,
    root,
    listPath,
    db,
    fetched,
    advance: () => advanceSource(node.h, node.c, plan, "assessor"),
    status: () =>
      node.h.invoke<SourceWorkerStatus>(
        "SourceWorker",
        "pinal~assessor",
        "status",
      ),
  };
}

test("a listed parcel is stored, registered with one step per reader, and handed to the record feeder once per turn", async (t) => {
  const n = await pinal(t, { ids: ["001", "002", "003"] });
  await n.advance();

  assert.deepEqual(n.fetched, ["001", "002", "003"]);
  assert.deepEqual(n.db.select().from(requests).all(), []);
  const saved = n.db.select().from(records).all();
  assert.equal(saved.length, 3);
  const second = saved.find((r) => r.recordIndex === 2)!;
  const key = {
    fips: FIPS,
    configCommit: COMMIT_A,
    sourceId: "assessor",
    runId: second.runId,
    recordIndex: 2,
  };
  assert.equal(second.archiveId, sourceArchiveKey(key));
  assert.equal(second.kind, "source");
  assert.equal(second.row, parcel("002"));
  assert.equal(
    second.recordKey,
    sourceRecordKey({ sourceId: "assessor", row: parcel("002") }),
  );
  assert.equal(second.sha256, sha256("zip:" + parcel("002")));
  assert.ok(existsSync(join(n.root, second.location)));
  const readers = n.db
    .select()
    .from(steps)
    .all()
    .filter((s) => s.archiveId === second.archiveId);
  assert.deepEqual(
    readers.map((s) => [s.consumerId, s.status, s.publicationGroup]).sort(),
    [
      ["transform:parcel_detail:county", "ready", "County"],
      ["transform:parcel_detail:sales_history", "ready", "Sales History"],
      ["transform:parcel_detail:tax", "ready", "Tax"],
    ],
  );
  assert.ok(readers.every((s) => s.configCommit === COMMIT_A && !s.attempts));

  const status = await n.status();
  assert.equal(status.expected, 3);
  assert.equal(status.prepared, 3);
  assert.equal(status.listDone, true);
  assert.ok(!status.running);
  assert.equal(n.db.select().from(sources).get()?.progress.listDone, true);
  assert.deepEqual(
    n.h.sent.filter((m) => m.to === "RecordFeeder"),
    [{ to: "RecordFeeder", key: FIPS, method: "run", input: { c: n.c, plan } }],
  );
  await n.advance();
  assert.equal(n.fetched.length, 3);
});

test("a record is registered while the next is still downloading, and leading zeros keep parcels apart", async (t) => {
  const seen: number[] = [];
  const n = await pinal(t, {
    ids: ["042", "42"],
    source: { pacing },
    fetch: async () => {
      seen.push(n.db.select().from(records).all().length);
      return { ok: true, report: {} };
    },
  });
  await n.advance();
  assert.deepEqual(seen, [0, 1]);
  const keys = n.db.select({ key: records.recordKey }).from(records).all();
  assert.equal(new Set(keys.map((k) => k.key)).size, 2);
});

const limited = (seconds?: number) => ({
  ok: false as const,
  report: {
    error_kind: "rate_limited",
    ...(seconds ? { retry_after_seconds: seconds } : {}),
  },
});
const broken = { ok: false as const, report: { error: "HTTP 500" } };
const idOf = (row: string) =>
  (JSON.parse(row) as { parcel_id: string }).parcel_id;

test("pacing.concurrency is how many fetches run at once; a browser profile keeps its source at one", async (t) => {
  const peak = async (source: Record<string, unknown>) => {
    let running = 0;
    let most = 0;
    const n = await pinal(t, {
      ids: ["1", "2", "3", "4", "5", "6", "7"],
      source,
      fetch: async () => {
        most = Math.max(most, ++running);
        await new Promise((done) => setTimeout(done, 20));
        running--;
        return { ok: true, report: {} };
      },
    });
    await n.advance();
    assert.equal(n.db.select().from(records).all().length, 7);
    return most;
  };
  assert.equal(await peak({ pacing: { minGapMs: 100, concurrency: 3 } }), 3);
  assert.equal(await peak({ pacing: { minGapMs: 100 } }), 2);

  const profileDir = await tmpRoot(t, "profile-");
  await writeFile(
    join(profileDir, "DevToolsActivePort"),
    "9222\n/devtools/browser/abc\n",
  );
  assert.equal(
    await peak({
      browserPath: "/chrome",
      profileDir,
      pacing: { minGapMs: 100, concurrency: 3 },
    }),
    1,
  );
});

test("a failed row keeps its error, waits out its own back-off, and goes after new rows", async (t) => {
  let ok = false;
  const n = await pinal(t, {
    ids: ["1", "2", "3"],
    source: { batchSize: 1 },
    fetch: async (row) =>
      idOf(row) === "1" && !ok ? broken : { ok: true, report: {} },
  });
  const failure = () => n.db.select().from(requests).all()[0];
  await n.advance();
  assert.equal(failure().attempts, 1);
  assert.match(failure().lastError ?? "", /HTTP 500/);
  const firstDue = failure().nextRetryAt!;
  n.h.advanceClock(5000);
  await n.advance();
  await n.advance();
  assert.deepEqual(n.fetched, ["1", "2", "3"]);

  await n.advance();
  assert.deepEqual(n.fetched, ["1", "2", "3", "1"]);
  assert.equal(failure().attempts, 2);
  // Twice the first delay of 1000 ms, counted from the second failure.
  assert.equal(failure().nextRetryAt! - firstDue, 5000 + 1000);
  const waiting = await n.status();
  assert.equal(waiting.error, "Waiting to retry failed preparation");
  assert.equal(waiting.retries?.length, 1);
  assert.equal(waiting.prepared, 2);
  assert.equal(waiting.listDone, false);
  await n.advance();
  assert.equal(n.fetched.length, 4);

  ok = true;
  n.h.advanceClock(2000);
  await n.advance();
  const done = await n.status();
  assert.equal(done.prepared, 3);
  assert.equal(done.listDone, true);
  assert.equal(done.error, undefined);
  assert.deepEqual(done.retries, []);
});

test("a fetch that reports success without a ZIP is a failed row", async (t) => {
  const n = await pinal(t, {
    ids: ["1"],
    fetch: async (_row, args) => {
      await rm(cliFlag(args, "--output-zip"));
      return { ok: true, report: {} };
    },
  });
  await n.advance();
  assert.deepEqual(n.db.select().from(records).all(), []);
  const row = n.db.select().from(requests).get();
  assert.equal(row?.attempts, 1);
  assert.match(row?.lastError ?? "", /ZIP|ENOENT/);
});

test("a push-back from the site starts nothing new and is not held against the rows in flight", async (t) => {
  const release = Promise.withResolvers<void>();
  const n = await pinal(t, {
    ids: ["1", "2", "3", "4", "5"],
    source: { pacing: { minGapMs: 100, concurrency: 2 } },
    fetch: async (row) => {
      if (idOf(row) === "1") {
        await release.promise;
        return { ok: true, report: {} };
      }
      if (idOf(row) === "2") {
        setTimeout(release.resolve, 20);
        return limited(120);
      }
      return { ok: true, report: {} };
    },
  });
  await n.advance();
  assert.deepEqual(n.fetched.sort(), ["1", "2"]);
  const left = n.db.select().from(requests).all();
  assert.deepEqual(
    left.map((r) => [idOf(r.row), r.attempts, r.nextRetryAt]),
    ["2", "3", "4", "5"].map((id) => [id, 0, null]),
  );
  const status = await n.status();
  assert.equal(status.prepared, 1);
  const before = n.fetched.length;
  n.h.advanceClock(119_000);
  await n.advance();
  assert.equal(n.fetched.length, before);
  n.h.advanceClock(1_000);
  await n.advance();
  assert.ok(n.fetched.length > before);
  assert.ok(status.blockedUntil);
});

test("a download counts even if its slot could not be given back", async () => {
  const got = { ok: true as const, report: {} };
  const release = () => Promise.reject(Error("Pacer unavailable"));
  const cli = paced(async () => got, { ...openGate(), release });
  assert.equal(await cli([]), got);
});

test("an edited list fetches only its new rows, and going back to the first list misses nothing", async (t) => {
  const n = await pinal(t, {
    ids: ["1", "2", "3"],
    source: { batchSize: 1 },
  });
  await n.advance();
  await writeFile(n.listPath, csv("4", "1", "5"));
  for (let i = 0; i < 3; i++) await n.advance();
  assert.deepEqual(n.fetched, ["1", "4", "5"]);
  assert.deepEqual(n.db.select().from(requests).all(), []);
  const status = await n.status();
  assert.deepEqual([status.expected, status.prepared], [3, 3]);
  assert.equal(status.listDone, true);

  await writeFile(n.listPath, csv("1", "2", "3"));
  for (let i = 0; i < 3; i++) await n.advance();
  assert.deepEqual(n.fetched, ["1", "4", "5", "2", "3"]);
  const saved = n.db.select().from(records).all();
  assert.equal(new Set(saved.map((r) => r.archiveId)).size, 5);
  assert.equal(new Set(saved.map((r) => r.recordKey)).size, 5);
});

test("an edited list replaces the old rows even if the node loses the county meanwhile", async (t) => {
  let edited = false;
  const n = await pinal(t, {
    ids: ["1", "2", "3"],
    source: { batchSize: 1 },
    hooks: {
      afterRun: async (service, _key, name) => {
        if (service !== "SourceWorker" || name !== "save-progress" || !edited)
          return;
        edited = false;
        await writeOwner(n.ownerFile, "other-node");
      },
    },
  });
  await n.advance();
  await writeFile(n.listPath, csv("4"));
  edited = true;
  await n.advance();
  assert.match((await n.status()).error ?? "", /Assignment changed/);

  await writeOwner(n.ownerFile);
  n.h.advanceClock(1000);
  await n.advance();
  assert.deepEqual(n.fetched, ["1", "4"]);
  assert.deepEqual(n.db.select().from(requests).all(), []);
});

test("a list larger than one transaction, cut off while it was added, is completed before it counts as listed", async (t) => {
  const ids = Array.from({ length: 2500 }, (_, i) => String(i + 1));
  let cut = true;
  const n = await pinal(t, {
    ids,
    source: { batchSize: 1 },
    hooks: {
      beforeRun: (service, _key, name) => {
        if (service === "SourceWorker" && name === "save-progress" && cut) {
          cut = false;
          // As if the process died with only the first rows in.
          n.db.delete(requests).where(gt(requests.recordIndex, 1000)).run();
          throw Error("crash");
        }
      },
    },
  });
  await assert.rejects(n.advance(), /crash/);
  assert.equal(n.db.select().from(requests).all().length, 1000);
  await n.advance();
  assert.equal(n.db.select().from(requests).all().length, 2499);
  assert.equal((await n.status()).expected, 2500);
});

test("a list the previous release named but never wrote down is listed, not taken for finished", async (t) => {
  const n = await pinal(t, { ids: ["1", "2"] });
  const { id } = await readList(n.listPath);
  const progress = {
    sourceId: "assessor",
    configCommit: COMMIT_A,
    list: id,
    listDone: false,
    expected: 2,
    prepared: 0,
  };
  n.db
    .insert(sources)
    .values({ sourceId: "assessor", configCommit: COMMIT_A, progress })
    .run();
  await n.advance();
  assert.deepEqual(n.fetched, ["1", "2"]);
  assert.equal((await n.status()).listDone, true);
});

test("a crash after the ZIP is stored neither fetches the row again nor loses it", async (t) => {
  let crash = true;
  const n = await pinal(t, {
    ids: ["1", "2"],
    source: { pacing },
    hooks: {
      beforeRun: (service, _key, name) => {
        if (service === "FetchRecord" && name === "save" && crash) {
          crash = false;
          throw Error("crash");
        }
      },
    },
  });
  await assert.rejects(n.advance(), /crash/);
  assert.equal(n.db.select().from(records).all().length, 0);
  assert.equal(n.db.select().from(steps).all().length, 0);
  assert.equal(n.db.select().from(requests).all().length, 2);
  await n.advance();
  assert.deepEqual(n.fetched, ["1", "2"]);
  assert.equal(n.db.select().from(records).all().length, 2);
  assert.equal(n.db.select().from(steps).all().length, 6);
});

test("saving a record twice changes nothing, and a record whose ZIP is being deleted takes no more steps", async (t) => {
  let again = false;
  const n = await pinal(t, {
    ids: ["1"],
    hooks: {
      afterRun: (service, _key, name) => {
        if (service === "FetchRecord" && name === "save" && !again) {
          again = true;
          throw Error("crash");
        }
      },
    },
  });
  await assert.rejects(n.advance(), /crash/);
  const [record] = n.db.select().from(records).all();
  await n.advance();
  assert.deepEqual(n.db.select().from(records).all(), [record]);
  assert.equal(n.db.select().from(steps).all().length, 3);
  assert.equal((await n.status()).listDone, true);

  n.db.delete(steps).run();
  n.db.update(records).set({ cleanupPhase: "deleting" }).run();
  const { sourceId, configCommit, runId, recordIndex, recordKey, row } = record;
  n.db
    .insert(requests)
    .values({
      sourceId: sourceId!,
      configCommit,
      runId,
      recordIndex: recordIndex!,
      recordKey,
      row: row!,
    })
    .run();
  await n.h.invoke("FetchRecord", "again", "run", {
    c: n.c,
    plan,
    sourceId: "assessor",
    runId,
    recordIndex: 1,
  });
  assert.equal(n.db.select().from(steps).all().length, 0);
  assert.equal(n.db.select().from(requests).all().length, 0);
});

test("records sort in the order they were saved, however long a save took", async (t) => {
  const others = Promise.withResolvers<void>();
  let saves = 0;
  const n = await pinal(t, {
    ids: ["1", "2", "3", "4", "5", "6"],
    source: { pacing: { minGapMs: 100, concurrency: 2 } },
    hooks: {
      beforeRun: async (service, _key, name) => {
        if (service !== "FetchRecord" || name !== "save") return;
        if (++saves === 1) return others.promise;
        n.h.advanceClock(10);
        if (saves === 6) others.resolve();
      },
    },
  });
  await n.advance();
  const ids = n.db.select({ id: records.archiveId }).from(records);
  const saved = ids.orderBy(sql`rowid`).all();
  assert.equal(saved.length, 6);
  assert.deepEqual(
    n.db
      .select({ id: records.archiveId })
      .from(records)
      .orderBy(records.registeredAt, records.archiveId)
      .all(),
    saved,
  );
});

test("a county that has not been migrated is left alone", async (t) => {
  const n = await pinal(t, { ids: ["1"] });
  const root = await tmpRoot(t, "unmigrated-");
  const worker = createRuntimeHarness(
    services(n.cfg, "http://127.0.0.1:1", async () => n.cfg, { root })
      .definitions as unknown as ServiceDef[],
  );
  await advanceSource(worker, n.c, plan, "assessor");
  assert.equal(existsSync(join(root, "counties")), false);
  assert.deepEqual(worker.sent, [
    {
      to: "HarvestFleet",
      key: "studio",
      method: "sourceDone",
      input: { name: "pinal", sourceId: "assessor", again: false },
    },
  ]);
});

test("losing the assignment or disk space in mid-turn starts nothing new and keeps what was in flight", async (t) => {
  const n = await pinal(t, {
    ids: ["1", "2", "3", "4"],
    source: { pacing },
    fetch: async (row) => {
      if (idOf(row) === "2") await writeOwner(n.ownerFile, "other-node");
      return { ok: true, report: {} };
    },
  });
  await n.advance();
  assert.deepEqual(n.fetched, ["1", "2"]);
  assert.equal(n.db.select().from(records).all().length, 1);
  assert.match((await n.status()).error ?? "", /Assignment changed/);
  await writeOwner(n.ownerFile);
  n.h.advanceClock(1000);
  await n.advance();
  assert.deepEqual(n.fetched, ["1", "2", "3", "4"]);
  assert.equal(n.db.select().from(records).all().length, 4);

  let checks = 0;
  const full = await pinal(t, {
    ids: ["1", "2", "3", "4"],
    source: { pacing },
    hooks: {
      beforeInvoke: (service, _key, method) => {
        if (service === "GarbageCollector" && method === "status") checks++;
      },
    },
    fetch: async (row) => {
      if (idOf(row) === "2") {
        full.h.advanceClock(5000);
        full.h.stores.set(
          "GarbageCollector::studio",
          new Map([["status", { diskPressure: { level: "critical" } }]]),
        );
      }
      return { ok: true, report: {} };
    },
  });
  await full.advance();
  assert.deepEqual(full.fetched, ["1", "2"]);
  assert.equal(full.db.select().from(records).all().length, 2);
  assert.equal(checks, 1);
});

const datedPlan: CountyPlan = {
  ...plan,
  sources: { assessor: { mode: "list", host: "assessor.pinal.example.org" } },
};
/** A date-window source whose listing answers from `days`. */
async function dated(
  t: TestContext,
  days: Record<string, string[] | "truncated">,
  source: Record<string, unknown>,
  fetch?: (row: string) => ReturnType<Cli>,
) {
  const listed: string[] = [];
  const n = await pinal(t, {
    source: { list: undefined, pacing, ...source },
    fetch,
    list: async (args) => {
      const date = cliFlag(args, "--from");
      listed.push(date);
      const day = days[date] ?? [];
      const ids = day === "truncated" ? ["x"] : day;
      await writeFile(
        cliFlag(args, "--output-jsonl"),
        ids.map((id) => parcel(id) + "\n").join(""),
      );
      const report = { count: ids.length, truncated: day === "truncated" };
      return { ok: true, report };
    },
  });
  const advance = () => advanceSource(n.h, n.c, datedPlan, "assessor");
  return { ...n, listed, advance };
}
const backfill = { startFrom: "2026-12-03", through: "2026-12-01" };

test("a backfill lists each date once, retries cut-off listings and failed rows, and moves on meanwhile", async (t) => {
  let ok = false;
  const days: Record<string, string[] | "truncated"> = {
    "2026-12-03": ["a", "b", "c"],
    "2026-12-02": "truncated",
    "2026-12-01": ["d"],
  };
  const n = await dated(t, days, { backfill, batchSize: 2 }, async (row) =>
    idOf(row) === "a" && !ok ? broken : { ok: true, report: {} },
  );
  await n.advance();
  assert.equal((await n.status()).cursor, "2026-12-03");
  await n.advance();
  assert.deepEqual(n.listed, ["2026-12-03"]);
  assert.deepEqual(n.fetched, ["a", "b", "c"]);
  assert.equal((await n.status()).cursor, "2026-12-02");
  await n.advance();
  await n.advance();
  assert.deepEqual(n.listed, ["2026-12-03", "2026-12-02", "2026-12-01"]);
  assert.equal(n.fetched.at(-1), "d");
  const waiting = await n.status();
  assert.equal(waiting.cursor, "2026-11-30");
  assert.equal(waiting.prepared, 3);
  assert.deepEqual(
    waiting.retries?.map((r) => r.date),
    ["2026-12-03", "2026-12-02"],
  );

  ok = true;
  days["2026-12-02"] = ["e"];
  n.h.advanceClock(2000);
  await n.advance();
  await n.advance();
  assert.deepEqual(n.fetched.slice(-2), ["a", "e"]);
  const done = await n.status();
  assert.deepEqual(done.retries, []);
  assert.equal(done.prepared, 5);
  assert.equal(done.error, undefined);
  assert.equal(n.db.select().from(records).all().length, 5);
});

test("recent days go before the backfill and remember where they got to", async (t) => {
  const n = await dated(
    t,
    { "2026-12-18": ["r"], "2026-12-03": ["h"] },
    { backfill, recent: { timeZone: "UTC", runAt: "02:00", lookbackDays: 1 } },
  );
  await n.advance();
  assert.deepEqual(n.listed, ["2026-12-18"]);
  assert.equal((await n.status()).lastRecent, "2026-12-19");
  await n.advance();
  assert.deepEqual(n.listed, ["2026-12-18", "2026-12-03"]);
  assert.deepEqual(n.fetched, ["r", "h"]);
});

test("a window listed again skips what it already fetched, even if the site changed the order", async (t) => {
  const days = { "2026-12-03": ["a", "b"] };
  const n = await dated(t, days, {
    backfill: { ...backfill, through: "2026-12-03" },
  });
  await n.advance();
  const before = n.db.select().from(records).all();
  // The previous release stopped after the last row, before moving on.
  n.db.delete(sources).run();
  days["2026-12-03"] = ["c", "b", "a"];
  await n.advance();
  assert.deepEqual(n.fetched, ["a", "b", "c"]);
  const after = n.db.select().from(records).all();
  assert.deepEqual(after.slice(0, 2), before);
  assert.equal(new Set(after.map((r) => r.archiveId)).size, 3);
});

test("a rate limit while listing holds the source and leaves the date to be listed", async (t) => {
  let hold = true;
  const n = await pinal(t, {
    source: { list: undefined, pacing, backfill },
    list: async (args) => {
      if (hold) return limited(300);
      await writeFile(cliFlag(args, "--output-jsonl"), "");
      return { ok: true, report: { count: 0 } };
    },
  });
  const advance = () => advanceSource(n.h, n.c, datedPlan, "assessor");
  await advance();
  const held = await n.status();
  assert.equal(held.cursor, "2026-12-03");
  assert.deepEqual(held.retries, []);
  hold = false;
  n.h.advanceClock(299_000);
  await advance();
  assert.equal((await n.status()).cursor, "2026-12-03");
  n.h.advanceClock(1_000);
  await advance();
  assert.equal((await n.status()).cursor, "2026-12-02");
});

test("a bulk source is one fetch, and a joined dataset is dispatched once its last source finishes", async (t) => {
  const joined: CountyPlan = {
    ...plan,
    sources: {
      assessor: { mode: "direct", host: "assessor.pinal.example.org" },
      roll: { mode: "bulk", host: "assessor.pinal.example.org" },
    },
    datasets: {
      parcel_detail: { sources: ["assessor", "roll"], assemble: "by_parcel" },
    },
  };
  const n = await pinal(t, { ids: ["1", "2"], source: { batchSize: 1 } });
  const assemblies = () => n.h.sent.filter((m) => m.to === "DatasetAssembler");
  const saved = () => n.db.select().from(datasets).get();
  // Before the county also asked for its Tax group.
  const { tax: _tax, ...transforms } = joined.transforms;
  const { Tax: _Tax, ...publications } = joined.publications;
  const earlier = { ...joined, transforms, publications };
  await advanceSource(n.h, n.c, earlier, "roll");
  const roll = await n.h.invoke<SourceWorkerStatus>(
    "SourceWorker",
    "pinal~roll",
    "status",
  );
  assert.deepEqual([roll.expected, roll.prepared, roll.bulkDone], [1, 1, true]);
  assert.deepEqual(Object.keys(saved()!.completedSources), ["roll"]);
  assert.equal(saved()!.status, "waiting");
  assert.deepEqual(
    n.db
      .select()
      .from(steps)
      .all()
      .map((s) => [s.consumerId, s.status, s.assembler]),
    [["assemble:parcel_detail", "pending", "by_parcel"]],
  );
  await advanceSource(n.h, n.c, joined, "assessor");
  assert.equal(assemblies().length, 0);
  await advanceSource(n.h, n.c, joined, "assessor");
  assert.deepEqual(Object.keys(saved()!.completedSources).sort(), [
    "assessor",
    "roll",
  ]);
  assert.equal(saved()!.status, "ready");
  assert.deepEqual(saved()!.sources, ["assessor", "roll"]);
  assert.deepEqual(
    saved()!
      .transforms.map((target) => target.publicationGroup)
      .sort(),
    ["County", "Sales History", "Tax"],
  );
  assert.deepEqual(
    assemblies().map(({ key, input }) => [key, input]),
    [
      [
        `${FIPS}~parcel_detail~${COMMIT_A}`,
        { c: n.c, plan: joined, datasetId: "parcel_detail" },
      ],
    ],
  );
  await advanceSource(n.h, n.c, joined, "roll");
  assert.equal(n.fetched.length, 3);
});
