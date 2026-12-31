import assert from "node:assert/strict";
import { existsSync } from "node:fs";
import fsPromises, { readFile, rm, writeFile } from "node:fs/promises";
import { syncBuiltinESMExports } from "node:module";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test, type TestContext } from "node:test";
import { eq, gt, isNotNull, sql } from "drizzle-orm";
import { readList } from "../src/cli-prepare.ts";
import { CliTransportError } from "../src/cli-serve.ts";
import { adoptConfig, switchPlan } from "../src/config-change.ts";
import { openCountyDb, threadsMayWrite } from "../src/county-db.ts";
import type { CountyPlan } from "../src/county-plan.ts";
import {
  county,
  datasets,
  records,
  requests,
  sources,
  steps,
} from "../src/county-schema.ts";
import { sourceArchiveKey, sourceRecordKey } from "../src/input-state.ts";
import { paced } from "../src/mining-worker.ts";
import type { Cli } from "../src/mortgage-publish.ts";
import { day, MAX_UNLISTED_DAYS } from "../src/schedule.ts";
import { services } from "../src/services.ts";
import type { SourceWorkerStatus } from "../src/source-worker.ts";
import {
  advanceSource,
  advanceSourceBatched,
  cliFlag,
  COMMIT_A,
  COMMIT_B,
  COMMIT_C,
  createRuntimeHarness,
  handleFakeFetch,
  openGate,
  pacing,
  pinalConfig,
  pinalPlan,
  setupSharedNode,
  sha256,
  tmpRoot,
  watchSyncs,
  writeOwner,
  type HarnessHooks,
  type RuntimeHarness,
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
  const pins: (string | undefined)[] = [];
  const cli: Cli = async (args, _timeoutMs, env) => {
    if (args[1] === "list") return options.list!(args);
    let row = "";
    const saved = await handleFakeFetch(args, (raw) => {
      row = raw;
      pins.push(env?.ELEPHANT_CLI_CONFIGURATIONS_REF);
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
  t.after(() => node.runtime.close());
  const db = openCountyDb(root, FIPS);
  t.after(() => db.$client.close());
  return {
    ...node,
    root,
    listPath,
    db,
    fetched,
    /** The configuration version each fetch ran with. */
    pins,
    advance: () => advanceSource(node.h, node.c, plan, "assessor"),
    advanceBatched: () =>
      advanceSourceBatched(node.h, node.c, plan, "assessor"),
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
    [
      {
        to: "RecordFeeder",
        key: FIPS,
        method: "drain",
        input: { c: n.c, plan },
        idempotencyKey: `${COMMIT_A}:1:${Math.floor(Date.parse("2026-12-19T10:00:00Z") / 10_000)}`,
      },
    ],
  );
  await n.advance();
  assert.equal(n.fetched.length, 3);
});

test("Restate remembers an added list, and that nothing is left of it, only once both are on the disk", async (t) => {
  let synced = 0;
  const steps: [string, number][] = [];
  const n = await pinal(t, {
    ids: ["001", "002", "003"],
    source: { batchSize: 2 },
    hooks: {
      afterRun: (_service, _key, name) => {
        if (name === "add-list" || name === "left") steps.push([name, synced]);
        synced = 0;
      },
    },
  });
  const open = fsPromises.open;
  t.mock.method(fsPromises, "open", (async (path, ...rest) => {
    const file = await open(path, ...rest);
    if (String(path).endsWith(FIPS + ".sqlite-wal")) {
      const sync = file.sync.bind(file);
      file.sync = async () => {
        await sync();
        synced++;
      };
    }
    return file;
  }) as typeof open);
  await n.advance();
  await n.advance();
  assert.deepEqual(steps, [
    ["add-list", 1],
    ["left", 0],
    ["left", 1],
  ]);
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

const rejectAfter = (ms: number) =>
  new Promise<never>((_, reject) => {
    setTimeout(() => reject(Error("still waiting")), ms).unref();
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

/** Holds every ZIP between its download and its place in the storage. */
function holdStoring(t: TestContext) {
  const { link } = fsPromises;
  const storing = Promise.withResolvers<void>();
  t.mock.method(fsPromises, "link", async (from: string, to: string) => {
    await storing.promise;
    return link(from, to);
  });
  syncBuiltinESMExports();
  t.after(() => {
    t.mock.restoreAll();
    syncBuiltinESMExports();
  });
  return storing;
}

test("the next downloads start while ZIPs are being stored, with never more at the site than pacing allows", async (t) => {
  const storing = holdStoring(t);
  let atSite = 0;
  let most = 0;
  const both = Promise.withResolvers<void>();
  const four = Promise.withResolvers<void>();
  const n = await pinal(t, {
    ids: ["1", "2", "3", "4", "5", "6", "7", "8", "9"],
    source: { pacing: { minGapMs: 100, concurrency: 2 } },
    fetch: async () => {
      most = Math.max(most, ++atSite);
      if (atSite === 2) both.resolve();
      await both.promise;
      await new Promise((done) => setTimeout(done, 20));
      atSite--;
      if (n.fetched.length === 4) four.resolve();
      return { ok: true, report: {} };
    },
  });
  const turn = n.advanceBatched();
  await Promise.race([four.promise, turn, rejectAfter(5000)]);
  await new Promise((done) => setTimeout(done, 100));
  // A slow disk must not collect any number of ZIPs that are not stored yet.
  assert.equal(n.fetched.length, 4);
  assert.equal(n.db.select().from(records).all().length, 0);
  storing.resolve();
  await turn;
  assert.equal(most, 2);
  assert.equal(n.fetched.length, 9);
  assert.equal(n.db.select().from(records).all().length, 9);
});

test("a push-back while a ZIP is being stored starts nothing new and keeps the ZIPs", async (t) => {
  const storing = holdStoring(t);
  const refused = Promise.withResolvers<void>();
  const pause = () => new Promise<void>((done) => setTimeout(done, 250));
  const n = await pinal(t, {
    ids: ["1", "2", "3", "4", "5"],
    source: { pacing: { minGapMs: 100, concurrency: 2 } },
    fetch: async (row) => {
      if (idOf(row) === "3") {
        refused.resolve();
        return limited(120);
      }
      // The site refuses 3 while 2 is still downloading.
      if (idOf(row) === "2") {
        await refused.promise;
        await pause();
        void pause().then(() => storing.resolve());
      }
      return { ok: true, report: {} };
    },
  });
  const turn = n.advanceBatched();
  await Promise.race([turn, rejectAfter(5000)]);
  assert.deepEqual(n.fetched.sort(), ["1", "2", "3"]);
  assert.equal(n.db.select().from(records).all().length, 2);
  assert.deepEqual(
    n.db
      .select()
      .from(requests)
      .all()
      .map((r) => [idOf(r.row), r.attempts]),
    ["3", "4", "5"].map((id) => [id, 0]),
  );
  assert.ok((await n.status()).blockedUntil);
});

test("a turn takes 300 records, and asks for them with one statement", async (t) => {
  const ids = Array.from({ length: 301 }, (_, i) => String(i + 1));
  const n = await pinal(t, {
    ids,
    source: { pacing: { minGapMs: 0, concurrency: 50 } },
  });
  const { prepare } = DatabaseSync.prototype;
  const asked: string[] = [];
  t.mock.method(
    DatabaseSync.prototype,
    "prepare",
    function (this: DatabaseSync, query: string) {
      if (/^select .* from "requests" .*"record_index" = \?/.test(query))
        asked.push(query);
      return prepare.call(this, query);
    },
  );
  await n.advanceBatched();
  assert.equal(n.fetched.length, 300);
  assert.equal(asked.length, 1);
  await n.advanceBatched();
  assert.equal(n.fetched.length, 301);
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

test("a failed row keeps the reason the CLI gives after its command and script, and the log leaves it out", async (t) => {
  const warn = t.mock.method(console, "warn", () => {});
  const n = await pinal(t, {
    ids: ["1"],
    fetch: async () => ({
      ok: false,
      report: {
        command: "prepare",
        operation: "fetch",
        input: `data/transform-work/${"x".repeat(150)}/record.json`,
        script: { source: "assessor", mode: "direct", path: "p".repeat(150) },
        error: "Error: Pinal Assessor HTTP 503 for John Doe",
        error_kind: "workflow_failed",
      },
    }),
  });
  await n.advance();
  const { lastError } = n.db.select().from(requests).get()!;
  assert.match(lastError ?? "", /workflow_failed.*Pinal Assessor HTTP 503/);
  const log = warn.mock.calls.map((c) => c.arguments.join(" ")).join("\n");
  assert.match(log, /pinal\.assessor: .* record \d+ failed: see requests/);
  assert.doesNotMatch(log, /John Doe/);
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

test("a stored ZIP that new scripts find is not taken for one of theirs", async (t) => {
  let crash = true;
  const n = await pinal(t, {
    ids: ["1"],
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
  n.db.update(county).set({ configCommit: COMMIT_A }).run();
  const next = { ...plan, configCommit: COMMIT_B };
  const now = await switchPlan(n.db, next, plan);
  assert.equal(now.scriptsCommit, COMMIT_B);

  await advanceSource(n.h, n.c, now, "assessor");

  assert.deepEqual(n.fetched, ["1"]);
  // So a redo of old downloads takes it.
  assert.equal(recordOf(n, "1").fetchedCommit, null);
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
  // A new assignment can bring a new version, which would look for it in vain.
  assert.equal(n.db.select().from(records).all().length, 2);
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

/** What a source does after a round: starts the next one, or asks the fleet. */
const afterRound = (h: RuntimeHarness) => {
  const { to, method, input } = h.sent.at(-1)!;
  assert.ok(
    ["SourceWorker/advanceBatched", "HarvestFleet/sourceDone"].includes(
      `${to}/${method}`,
    ),
  );
  return { goesOn: to === "SourceWorker", input };
};

test("a source goes on by itself for an hour, then asks the fleet", async (t) => {
  const n = await pinal(t, {
    ids: ["1", "2", "3", "4", "5"],
    source: { batchSize: 1 },
  });
  const nextRound = async (afterMs: number) => {
    const { goesOn, input } = afterRound(n.h);
    assert.ok(goesOn);
    n.h.advanceClock(afterMs);
    await n.h.invoke("SourceWorker", "pinal~assessor", "advanceBatched", input);
  };
  await n.advance();
  await nextRound(1_800_000);
  await nextRound(1_799_000);
  await nextRound(1000);
  assert.deepEqual(afterRound(n.h), {
    goesOn: false,
    input: { name: "pinal", sourceId: "assessor", again: true },
  });
  assert.deepEqual(n.fetched, ["1", "2", "3", "4"]);

  // With nothing left it does not wait for the hour.
  await n.advance();
  assert.deepEqual(afterRound(n.h), {
    goesOn: false,
    input: { name: "pinal", sourceId: "assessor", again: false },
  });
});

test("a source goes on by itself only while the fleet would still start one", async (t) => {
  const n = await pinal(t, {
    ids: ["1", "2", "3"],
    source: { batchSize: 1 },
  });
  const pass = (level: string) => {
    n.h.stores.set(
      "GarbageCollector::studio",
      new Map([["status", { diskPressure: { level } }]]),
    );
    return n.h.invoke("HarvestFleet", "studio", "reconcile");
  };
  await pass("critical");
  await n.advance();
  assert.equal(afterRound(n.h).goesOn, false);
  await pass("low");
  await n.advance();
  assert.equal(afterRound(n.h).goesOn, true);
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

test("a site that cannot be listed is not walked to its first day, and goes on once a day can be", async (t) => {
  let broken = true;
  const listed: string[] = [];
  const n = await pinal(t, {
    source: {
      list: undefined,
      pacing,
      backfill: { startFrom: "2026-12-03", through: "2000-01-01" },
    },
    list: async (args) => {
      const date = cliFlag(args, "--from");
      listed.push(date);
      if (broken) return { ok: false, report: { error: "no browser" } };
      await writeFile(cliFlag(args, "--output-jsonl"), parcel(date) + "\n");
      return { ok: true, report: { count: 1 } };
    },
  });
  const advance = () => advanceSource(n.h, n.c, datedPlan, "assessor");
  for (let i = 0; i < 100; i++) await advance();
  const oldest = day("2026-12-03", -MAX_UNLISTED_DAYS);
  const held = await n.status();
  assert.equal(held.cursor, oldest);
  assert.equal(held.retries?.length, MAX_UNLISTED_DAYS);
  assert.match(held.error ?? "", /in a row could not be listed/);
  assert.equal(listed.length, MAX_UNLISTED_DAYS);

  // What an earlier release left: a year of failed days, some set aside.
  const { progress } = n.db.select().from(sources).get()!;
  const more = Array.from({ length: 365 }, (_, i) => day(oldest, -i));
  n.db
    .update(sources)
    .set({
      progress: {
        ...progress,
        cursor: day(oldest, -365),
        holding: undefined,
        retries: [
          ...progress.retries!,
          ...more.map((date) => ({
            ...progress.retries![0],
            date,
            run: `${date}-backfill-${progress.pass}`,
          })),
        ],
      },
    })
    .run();
  await advance();
  const back = await n.status();
  assert.equal(back.cursor, oldest);
  assert.equal(back.retries?.length, MAX_UNLISTED_DAYS);

  // All had their turn now, so they wait for a day or most of it.
  for (let i = 0; i < 40; i++) {
    n.h.advanceClock(7_200_000);
    for (let turn = 0; turn < 3; turn++) await advance();
  }
  broken = false;
  while (n.db.select().from(sources).get()!.progress.holding) {
    n.h.advanceClock(600_000);
    await advance();
  }
  // No time passes from here on.
  for (let i = 0; i < 80; i++) await advance();
  const done = await n.status();
  assert.deepEqual(done.retries, []);
  assert.equal(done.error, undefined);
  assert.ok(done.cursor! < oldest);
  // No day was left out.
  const ids = n.db.select().from(records).all().length;
  assert.equal(day("2026-12-03", -ids), done.cursor);
});

/** Lists 2026-12-03, -02 and -01 in vain, so all three wait for a retry. */
async function threeFailedDays(t: TestContext) {
  const days: Record<string, string[] | "truncated"> = {
    "2026-12-03": "truncated",
    "2026-12-02": "truncated",
    "2026-12-01": "truncated",
  };
  const n = await dated(t, days, { backfill });
  for (let i = 0; i < 3; i++) await n.advance();
  n.listed.length = 0;
  return { ...n, days };
}

test("the newest due day is retried first, however often it has failed", async (t) => {
  const n = await threeFailedDays(t);
  n.h.advanceClock(1000);
  await n.advance();
  n.h.advanceClock(2000);
  await n.advance();
  await n.advance();
  await n.advance();
  assert.deepEqual(n.listed, [
    "2026-12-03",
    "2026-12-03",
    "2026-12-02",
    "2026-12-01",
  ]);
});

test("raising backfill.through parks older failed days, and lowering it brings them back", async (t) => {
  const days: Record<string, string[] | "truncated"> = {
    "2026-12-03": ["a"],
    "2026-12-02": ["b", "c"],
    "2026-12-01": "truncated",
  };
  let ok = false;
  const n = await dated(t, days, { backfill }, async (row) =>
    idOf(row) === "c" && !ok ? broken : { ok: true, report: {} },
  );
  /** A turn after the operator applied another `through`, and the same `pass`. */
  const advance = (through: string) => {
    const own = structuredClone(n.c);
    own.sources.assessor.backfill!.through = through;
    n.cfg.counties.pinal = own;
    return advanceSource(n.h, own, datedPlan, "assessor");
  };
  for (let i = 0; i < 3; i++) await n.advance();
  assert.deepEqual(n.fetched, ["a", "b", "c"]);
  const before = await n.status();
  assert.equal(before.error, "Waiting to retry failed preparation");
  ok = true;
  days["2026-12-01"] = ["d"];
  n.h.advanceClock(86400000);

  await advance("2026-12-03");
  await advance("2026-12-03");
  assert.deepEqual(n.listed, ["2026-12-03", "2026-12-02", "2026-12-01"]);
  assert.deepEqual(n.fetched, ["a", "b", "c"]);
  const parked = await n.status();
  assert.deepEqual(parked.retries, []);
  assert.deepEqual(parked.parked, before.retries);
  // An older release finds them where it left them.
  const saved = n.db.select().from(sources).get()!.progress;
  assert.deepEqual(saved.retries, before.retries);
  assert.equal(parked.error, undefined);
  assert.equal(afterRound(n.h).goesOn, false);

  await advance("2026-12-01");
  await advance("2026-12-01");
  // The rest of the older day, and nothing that was already stored.
  assert.deepEqual(n.fetched, ["a", "b", "c", "c", "d"]);
  const done = await n.status();
  assert.deepEqual(done.retries, []);
  assert.equal(done.cursor, "2026-11-30");
  assert.equal(n.db.select().from(records).all().length, 4);
});

test("records that the site always refuses do not keep the next day waiting", async (t) => {
  // The site is on hold after five refusals, then takes one request a time.
  let asked = 5;
  const refused = ["r1", "r2", "r3", "r4", "r5", "r6"];
  const n = await dated(
    t,
    { "2026-12-03": refused, "2026-12-02": ["good"] },
    { backfill },
    async (row) => {
      if (asked-- <= 0) return limited(1);
      return idOf(row) === "good" ? { ok: true, report: {} } : broken;
    },
  );
  // Five records, the sixth, one of them again, and then the next day.
  for (let i = 0; i < 4; i++) {
    await n.advance();
    asked = 1;
    n.h.advanceClock(100_000);
  }
  assert.equal(n.fetched.at(-1), "good");
  assert.deepEqual(
    (await n.status()).retries?.map((r) => r.date),
    ["2026-12-03"],
  );
});

test("a failed day that always holds the site does not keep an older one from its retry", async (t) => {
  let asked = 9;
  const n = await dated(
    t,
    { "2026-12-03": ["r1", "r2"], "2026-12-02": ["once"] },
    { backfill },
    async () => (asked-- > 0 ? broken : limited(1)),
  );
  for (let i = 0; i < 3; i++) await n.advance();
  assert.deepEqual(n.fetched, ["r1", "r2", "once"]);
  for (let i = 0; i < 2; i++) {
    asked = 1;
    n.h.advanceClock(100_000);
    await n.advance();
  }
  assert.equal(n.fetched.at(-1), "once");
});

test("a day that meets the closed gate, without a request to the site, keeps its turn", async (t) => {
  // Each failed record closes the gate as the last request of its turn.
  let asked = 4;
  const n = await dated(
    t,
    { "2026-12-03": ["r1", "r2", "r3", "r4"], "2026-12-02": ["good"] },
    { backfill, batchSize: 1 },
    async (row) => {
      if (asked-- <= 0)
        return {
          ok: false,
          report: { error_kind: "rate_limited", unasked: true },
        };
      return idOf(row) === "good" ? { ok: true, report: {} } : broken;
    },
  );
  for (let i = 0; i < 3; i++) {
    do await n.advance();
    while (!(await n.status()).blockedUntil);
    asked = 1;
    n.h.advanceClock(100_000);
  }
  assert.equal(n.db.select().from(records).all().length, 1);
});

test("a failed day whose every record closes the gate does not keep an older one from its retry", async (t) => {
  let asked = 9;
  let served = false;
  const n = await dated(
    t,
    { "2026-12-03": ["r1", "r2", "r3"], "2026-12-02": ["once"] },
    { backfill, batchSize: 1 },
    async (row) => {
      if (asked-- <= 0)
        return {
          ok: false,
          report: { error_kind: "rate_limited", unasked: true },
        };
      served ||= asked < 1 && idOf(row) === "once";
      return broken;
    },
  );
  for (let i = 0; i < 8; i++) await n.advance();
  for (let i = 0; i < 4; i++) {
    asked = 1;
    n.h.advanceClock(86_400_000);
    do await n.advance();
    while (!(await n.status()).blockedUntil);
  }
  assert.ok(served);
});

test("a failed day that closes the gate halfway through each turn takes no second probe in a row", async (t) => {
  let asked = 99;
  let probes: string[] = [];
  const n = await dated(
    t,
    { "2026-12-03": ["r1", "r2", "r3"], "2026-12-02": ["s1", "s2", "s3"] },
    { backfill, batchSize: 3 },
    async (row) => {
      if (asked-- <= 0)
        return {
          ok: false,
          report: { error_kind: "rate_limited", unasked: true },
        };
      probes.push(idOf(row)[0]);
      return broken;
    },
  );
  for (let i = 0; i < 6; i++) {
    await n.advance();
    n.h.advanceClock(10);
  }
  probes = [];
  for (let i = 0; i < 8; i++) {
    asked = 1;
    n.h.advanceClock(86_400_000);
    // The turn with the probe, and one that is turned away as a whole.
    await n.advance();
    n.h.advanceClock(100_000);
    await n.advance();
  }
  assert.doesNotMatch(probes.join(""), /rrr|sss/);
});

test("while a day closes the gate, days that failed just now do not keep an older one from its retry", async (t) => {
  // Three requests a day. Each record fails twice.
  let asked = 0;
  const tries = new Map<string, number>();
  const days = Object.fromEntries(
    Array.from({ length: 29 }, (_, i) => {
      const date = `2026-12-${String(30 - i).padStart(2, "0")}`;
      return [date, [date]];
    }),
  );
  const n = await dated(
    t,
    days,
    {
      backfill: { startFrom: "2026-12-30", through: "2026-12-02" },
      batchSize: 1,
    },
    async (row) => {
      if (asked-- <= 0)
        return {
          ok: false,
          report: { error_kind: "rate_limited", unasked: true },
        };
      const id = idOf(row);
      tries.set(id, (tries.get(id) ?? 0) + 1);
      return tries.get(id)! > 2 ? { ok: true, report: {} } : broken;
    },
  );
  for (let i = 0; i < 8; i++) {
    asked = 3;
    n.h.advanceClock(86_400_000);
    do await n.advance();
    while (!(await n.status()).blockedUntil);
  }
  assert.equal(tries.get("2026-12-30"), 3);
});

const hopeless = {
  "holds the site": () => limited(1),
  "breaks the listing": () => ({ ok: true, report: { count: 1 } }),
};
for (const [what, answer] of Object.entries(hopeless))
  test(`an old day that always ${what} does not keep new days waiting`, async (t) => {
    const listed: string[] = [];
    let hold = false;
    const n = await pinal(t, {
      source: { list: undefined, pacing, backfill },
      list: async (args) => {
        const date = cliFlag(args, "--from");
        listed.push(date);
        if (date === "2026-12-03")
          return hold ? answer() : { ok: false, report: {} };
        await writeFile(cliFlag(args, "--output-jsonl"), "");
        return { ok: true, report: { count: 0 } };
      },
    });
    for (let i = 0; i < 4; i++) {
      await advanceSource(n.h, n.c, datedPlan, "assessor");
      hold = true;
      n.h.advanceClock(1000);
    }
    assert.deepEqual(listed, [
      "2026-12-03",
      "2026-12-03",
      "2026-12-02",
      "2026-12-03",
    ]);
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

/** What the fleet does when the county gets another configuration. */
async function adopt(n: { root: string }, next: CountyPlan, before = plan) {
  const own = openCountyDb(n.root, FIPS);
  await adoptConfig(own, next, before).finally(() => own.$client.close());
}
const nextPlan = pinalPlan(COMMIT_B);
/** One transform more, which has to read every parcel. */
const withRolls: CountyPlan = {
  ...nextPlan,
  transforms: { ...nextPlan.transforms, rolls: { dataset: "parcel_detail" } },
  publications: { ...nextPlan.publications, County: ["county", "rolls"] },
};
type Node = Awaited<ReturnType<typeof pinal>>;
const recordOf = (n: Node, id: string) =>
  n.db
    .select()
    .from(records)
    .where(eq(records.row, parcel(id)))
    .get()!;
/** All readers are done with these parcels, and their ZIPs were cleaned up. */
async function cleanUp(n: Node, ...ids: string[]) {
  for (const id of ids) {
    const { archiveId, location } = recordOf(n, id);
    await rm(join(n.root, location));
    n.db
      .update(steps)
      .set({ status: "completed" })
      .where(eq(steps.archiveId, archiveId))
      .run();
    n.db
      .update(records)
      .set({ cleanupPhase: "deleted" })
      .where(eq(records.archiveId, archiveId))
      .run();
  }
}
const stepsOf = (n: Node, id: string) =>
  Object.fromEntries(
    n.db
      .select()
      .from(steps)
      .where(eq(steps.archiveId, recordOf(n, id).archiveId))
      .all()
      .map((s) => [s.transformId ?? s.assembler, s.status]),
  );

test("after a configuration change only missing parcels are fetched, with the new version", async (t) => {
  const n = await pinal(t, {
    ids: ["1", "2", "3"],
    source: { batchSize: 1 },
    fetch: async (row) =>
      idOf(row) === "1" ? broken : { ok: true, report: {} },
  });
  await n.advance();
  await n.advance();
  assert.deepEqual(n.fetched, ["1", "2"]);
  await adopt(n, nextPlan);

  // A call that was still queued with the old plan.
  await n.advance();
  assert.equal(n.fetched.length, 2);
  assert.equal(n.db.$count(sources).sync(), 1);

  await advanceSource(n.h, n.c, nextPlan, "assessor");
  assert.deepEqual(n.fetched, ["1", "2", "3"]);
  assert.deepEqual(n.pins, [COMMIT_A, COMMIT_A, COMMIT_B]);
  const [failed] = n.db.select().from(requests).all();
  assert.deepEqual([failed.row, failed.attempts], [parcel("1"), 1]);
  const { expected, prepared } = await n.status();
  assert.deepEqual([expected, prepared], [3, 2]);
});

test("a new transform gets deleted ZIPs back into the same records, after every missing parcel", async (t) => {
  let ok = false;
  const n = await pinal(t, {
    ids: ["1", "2", "3", "4", "5"],
    source: { batchSize: 3 },
    fetch: async (row) =>
      idOf(row) === "2" && n.pins.at(-1) === COMMIT_B && !ok
        ? broken
        : { ok: true, report: {} },
  });
  await n.advance();
  await cleanUp(n, "1", "2");
  // The deletion of this one was decided, but has not happened yet.
  await cleanUp(n, "3");
  const third = eq(records.row, parcel("3"));
  n.db.update(records).set({ cleanupPhase: "deleting" }).where(third).run();
  const before = recordOf(n, "1");
  n.fetched.length = 0;
  await adopt(n, withRolls);
  const advance = () => advanceSource(n.h, n.c, withRolls, "assessor");

  await advance();
  assert.deepEqual(n.fetched.slice(0, 2), ["4", "5"]);
  assert.deepEqual(n.fetched.slice(2).sort(), ["1", "2"]);
  // The same record as before, with a ZIP again.
  const after = recordOf(n, "1");
  assert.equal(after.cleanupPhase, null);
  assert.deepEqual(
    { ...after, cleanupPhase: "deleted" },
    {
      ...before,
      configCommit: COMMIT_B,
      fetchedCommit: COMMIT_B,
    },
  );
  assert.ok(existsSync(join(n.root, before.location)));
  assert.equal(n.db.$count(records).sync(), 5);
  assert.deepEqual(stepsOf(n, "1"), {
    county: "completed",
    tax: "completed",
    sales_history: "completed",
    rolls: "ready",
  });
  // Fetching again is no progress of the source, and neither is failing.
  const status = await n.status();
  assert.deepEqual([status.expected, status.prepared], [5, 5]);
  assert.equal(status.listDone, true);
  assert.equal(status.error, undefined);
  const open = () =>
    n.db
      .select()
      .from(requests)
      .orderBy(requests.recordIndex)
      .all()
      .map((r) => [idOf(r.row), r.attempts]);
  assert.deepEqual(open(), [
    ["2", 1],
    ["3", 0],
  ]);

  ok = true;
  await advance();
  assert.equal(n.fetched.length, 4, "one waits for its turn, one for its ZIP");
  assert.deepEqual(open(), [
    ["2", 1],
    ["3", 0],
  ]);
  n.h.advanceClock(2000);
  n.db.update(records).set({ cleanupPhase: "deleted" }).where(third).run();
  await advance();
  assert.deepEqual(n.fetched.slice(4).sort(), ["2", "3"]);
  assert.deepEqual(open(), []);
  assert.equal((await n.status()).prepared, 5);
  await advance();
  assert.equal(n.fetched.length, 6);
});

test("the deletion of an old ZIP is on the disk before a new one takes its place", async (t) => {
  const seen: string[] = [];
  const n = await pinal(t, {
    ids: ["1"],
    fetch: async () => {
      seen.push("downloaded");
      return { ok: true, report: {} };
    },
  });
  await n.advance();
  await cleanUp(n, "1");
  n.db.update(records).set({ cleanupPhase: "deleting" }).run();
  await adopt(n, withRolls);
  n.db.update(records).set({ cleanupPhase: "deleted" }).run();
  const place = join(n.root, recordOf(n, "1").location);
  watchSyncs(t, () => seen.push("synced"));
  seen.length = 0;

  await advanceSourceBatched(n.h, n.c, withRolls, "assessor");

  assert.ok(existsSync(place));
  assert.deepEqual(seen.slice(0, 2), ["synced", "downloaded"]);
});

test("a rate limit while catching up holds the source without counting against the parcel", async (t) => {
  let hold = true;
  const n = await pinal(t, {
    ids: ["1"],
    fetch: async () =>
      hold && n.pins.at(-1) === COMMIT_B
        ? limited(300)
        : { ok: true, report: {} },
  });
  await n.advance();
  await cleanUp(n, "1");
  await adopt(n, withRolls);
  const advance = () => advanceSource(n.h, n.c, withRolls, "assessor");
  await advance();
  assert.equal(n.db.select().from(requests).get()?.attempts, 0);
  hold = false;
  n.h.advanceClock(299_000);
  await advance();
  assert.equal(n.fetched.length, 2);
  n.h.advanceClock(1_000);
  await advance();
  assert.equal(stepsOf(n, "1").rolls, "ready");
});

test("a bulk source that is done stays done, and an unfinished one keeps its run", async (t) => {
  const bulk = (configCommit: string): CountyPlan => ({
    ...pinalPlan(configCommit),
    sources: { assessor: { mode: "bulk", host: "assessor.pinal.example.org" } },
  });
  let ok = false;
  const n = await pinal(t, {
    source: { list: undefined, pacing, backfill },
    fetch: async () => (ok ? { ok: true, report: {} } : broken),
  });
  const advance = (commit: string) =>
    advanceSource(n.h, n.c, bulk(commit), "assessor");
  await advance(COMMIT_A);
  await adopt(n, bulk(COMMIT_B), bulk(COMMIT_A));
  ok = true;
  n.h.advanceClock(2000);
  await advance(COMMIT_B);
  assert.equal(n.fetched.length, 2);
  assert.deepEqual(n.db.select().from(requests).all(), []);
  assert.deepEqual(
    n.db
      .select()
      .from(records)
      .all()
      .map((r) => r.runId),
    ["bulk-" + COMMIT_A],
  );
  assert.equal((await n.status()).bulkDone, true);

  await adopt(n, bulk(COMMIT_C), bulk(COMMIT_B));
  await advance(COMMIT_C);
  assert.equal((await n.status()).bulkDone, true);
  // A crash can come after the file is stored and before that is noted.
  n.db
    .update(sources)
    .set({ progress: { sourceId: "assessor" } })
    .run();
  await advance(COMMIT_C);
  assert.equal((await n.status()).bulkDone, true);
  assert.equal(n.fetched.length, 2);
});

test("a source on another site is listed again, but fetches only what it does not have", async (t) => {
  const days = {
    "2026-12-18": ["r"],
    "2026-12-19": ["r"],
    "2026-12-03": ["a", "b"],
  };
  const n = await dated(t, days, {
    backfill,
    recent: { timeZone: "UTC", runAt: "02:00", lookbackDays: 1 },
  });
  for (let i = 0; i < 4; i++) await n.advance();
  assert.deepEqual(n.fetched, ["r", "a", "b"]);
  const moved: CountyPlan = {
    ...datedPlan,
    configCommit: COMMIT_B,
    sources: { assessor: { mode: "list", host: "new.pinal.example.org" } },
  };
  await adopt(n, moved, datedPlan);
  n.listed.length = 0;
  days["2026-12-03"] = ["c", "b", "a"];
  const advance = () => advanceSource(n.h, n.c, moved, "assessor");

  await advance();
  assert.deepEqual(n.listed, ["2026-12-18"]);
  // The next day comes while the backfill is still being listed again. Its
  // recent permits are mined again as always, since they may have changed.
  n.h.advanceClock(86400000);
  await advance();
  assert.deepEqual(n.listed, ["2026-12-18", "2026-12-19"]);
  assert.deepEqual(n.fetched, ["r", "a", "b", "r"]);

  for (let i = 0; i < 4; i++) await advance();
  assert.deepEqual(n.fetched, ["r", "a", "b", "r", "c"]);
  assert.deepEqual(n.listed.slice(2), [
    "2026-12-03",
    "2026-12-02",
    "2026-12-01",
  ]);
  assert.equal(
    n.db.select().from(sources).get()?.progress.relisting,
    undefined,
  );
});

test("a dataset that newly joins a finished source starts once the deleted ZIPs are back", async (t) => {
  const n = await pinal(t, { ids: ["1", "2"], source: { batchSize: 1 } });
  await n.advance();
  await n.advance();
  await cleanUp(n, "1", "2");
  const joined: CountyPlan = {
    ...nextPlan,
    datasets: {
      ...nextPlan.datasets,
      merged: { sources: ["assessor"], assemble: "by_parcel" },
    },
    transforms: { ...nextPlan.transforms, rolls: { dataset: "merged" } },
    publications: { ...nextPlan.publications, County: ["county", "rolls"] },
  };
  await adopt(n, joined);
  const advance = () => advanceSource(n.h, n.c, joined, "assessor");
  const joins = () => n.h.sent.filter((m) => m.to === "DatasetAssembler");

  await advance();
  assert.equal(n.fetched.length, 3);
  assert.equal(joins().length, 0);
  await advance();
  await advance();
  assert.equal(n.fetched.length, 4);
  assert.equal(joins().length, 1);
  assert.equal(n.db.select().from(datasets).get()?.status, "ready");
  await advance();
  assert.equal(joins().length, 1);
});

test("FetchRecord reuses a shared params.json across fetches and classifies empty fetched ZIPs as failed rows", async (t) => {
  const paramsPaths: string[] = [];
  const n = await pinal(t, {
    ids: ["1", "2", "3"],
    source: { params: { region: "west", limit: 10 }, pacing },
    fetch: async (row, args) => {
      paramsPaths.push(cliFlag(args, "--params"));
      if (idOf(row) === "3") {
        await writeFile(cliFlag(args, "--output-zip"), Buffer.alloc(0));
      }
      return { ok: true, report: {} };
    },
  });
  await n.advance();

  assert.equal(paramsPaths.length, 3);
  assert.equal(new Set(paramsPaths).size, 1);
  assert.ok(existsSync(paramsPaths[0]));
  assert.ok(!paramsPaths[0].includes("transform-work"));
  assert.deepEqual(JSON.parse(await readFile(paramsPaths[0], "utf8")), {
    region: "west",
    limit: 10,
  });

  // Records 1 and 2 succeeded; record 3's empty ZIP is a failed row (retryable), not a halted source.
  assert.equal(n.db.select().from(records).all().length, 2);
  const failedReq = n.db.select().from(requests).get();
  assert.equal(failedReq?.attempts, 1);
  assert.match(failedReq?.lastError ?? "", /fetched ZIP is empty/i);
  assert.equal((await n.status()).error, "Waiting to retry failed preparation");
});

test("SourceWorker/advanceBatched fetches a batch in-process with zero FetchRecord invocations and respects concurrency", async (t) => {
  let running = 0;
  let peak = 0;
  let fetchRecordCalls = 0;
  const n = await pinal(t, {
    ids: ["1", "2", "3", "4", "5", "6"],
    source: { pacing: { minGapMs: 0, concurrency: 3 } },
    hooks: {
      beforeInvoke: (service) => {
        if (service === "FetchRecord") fetchRecordCalls++;
      },
    },
    fetch: async () => {
      peak = Math.max(peak, ++running);
      await new Promise((r) => setTimeout(r, 30));
      running--;
      return { ok: true, report: {} };
    },
  });
  await n.advanceBatched();
  assert.equal(fetchRecordCalls, 0);
  assert.equal(peak, 3);
  assert.equal(n.fetched.length, 6);
  assert.equal(n.db.select().from(records).all().length, 6);
  assert.equal(n.db.select().from(steps).all().length, 18);
  assert.equal(n.db.select().from(requests).all().length, 0);
  const st = await n.status();
  assert.equal(st.prepared, 6);
  assert.equal(st.listDone, true);
  assert.equal(n.h.sent.filter((m) => m.to === "RecordFeeder").length, 1);
});

test("a download waits for the county's database without holding up the node", async (t) => {
  if (!threadsMayWrite()) return t.skip("no thread may write");
  let locked = false;
  const n = await pinal(t, {
    ids: ["P-1"],
    fetch: async () => {
      locked = true;
      n.db.$client.exec("BEGIN IMMEDIATE");
      // Never comes if the main thread is the one that waits.
      setTimeout(() => n.db.$client.exec("COMMIT"), 300);
      return { ok: true, report: {} };
    },
  });

  await n.advanceBatched();

  assert.ok(locked);
  assert.equal(n.db.$count(records).sync(), 1);
  assert.equal(n.db.$count(requests).sync(), 0);
});

test("SourceWorker/advanceBatched retries CliTransportError in-process without burning request attempts", async (t) => {
  let tries = 0;
  const n = await pinal(t, {
    ids: ["1", "2"],
    source: { pacing },
    fetch: async (row) => {
      if (idOf(row) === "1" && ++tries <= 2)
        throw new CliTransportError("worker exited");
      return { ok: true, report: {} };
    },
  });
  await n.advanceBatched();
  assert.equal(tries, 3);
  assert.equal(n.db.select().from(records).all().length, 2);
  assert.equal(n.db.select().from(requests).all().length, 0);
});

test("SourceWorker/advanceBatched stops launching rows on rate limit or ownership loss while keeping finished rows", async (t) => {
  const n = await pinal(t, {
    ids: ["1", "2", "3", "4"],
    source: { pacing },
    fetch: async (row) =>
      idOf(row) === "2" ? limited(120) : { ok: true, report: {} },
  });
  await n.advanceBatched();
  assert.deepEqual(n.fetched, ["1", "2"]);
  assert.equal(n.db.select().from(records).all().length, 1);
  assert.ok((await n.status()).blockedUntil);
  assert.ok(
    n.db
      .select()
      .from(requests)
      .all()
      .every((r) => r.attempts === 0),
  );

  const owned = await pinal(t, {
    ids: ["1", "2", "3", "4"],
    source: { pacing },
    fetch: async (row) => {
      if (idOf(row) === "2") await writeOwner(owned.ownerFile, "other-node");
      return { ok: true, report: {} };
    },
  });
  await owned.advanceBatched();
  assert.deepEqual(owned.fetched, ["1", "2"]);
  assert.equal(owned.db.select().from(records).all().length, 2);
  assert.match((await owned.status()).error ?? "", /Assignment changed/);
});

test("SourceWorker/advanceBatched reuses an already stored source archive without re-fetching after a crash", async (t) => {
  const n = await pinal(t, {
    ids: ["1", "2"],
    source: { pacing },
    hooks: {
      repeatRun: (service, name) =>
        service === "SourceWorker" && name === "fetch-batch",
    },
  });
  await n.advanceBatched();
  // Even when fetch-batch is replayed completely, already-saved rows are skipped cleanly.
  assert.deepEqual(n.fetched, ["1", "2"]);
  assert.equal(n.db.select().from(records).all().length, 2);
  assert.equal(n.db.select().from(requests).all().length, 0);
});

const DAY_MS = 86_400_000;
const restricted = {
  ok: false as const,
  report: { error_kind: "workflow_failed", error: "Error: Restricted parcel" },
};
/** Lets the source try until nothing is waited for, a day at a time. */
async function wearOut(n: {
  h: { advanceClock: (ms: number) => void };
  advance: () => Promise<unknown>;
}) {
  for (let i = 0; i < 25; i++) {
    n.h.advanceClock(DAY_MS / 4);
    await n.advance();
  }
}

test("a list is done without a record that was given up, which is tried again a season later", async (t) => {
  let ok = false;
  const n = await pinal(t, {
    ids: ["1", "2"],
    fetch: async (row) =>
      idOf(row) === "1" && !ok ? restricted : { ok: true, report: {} },
  });
  await n.advance();
  assert.equal((await n.status()).listDone, false);
  await wearOut(n);
  const done = await n.status();
  assert.equal(done.listDone, true);
  assert.equal(done.prepared, 1);
  assert.equal(done.error, undefined);
  assert.deepEqual(done.retries, []);
  const left = n.db.select().from(requests).all();
  assert.equal(left.length, 1);
  assert.ok(left[0].gaveUpAt);
  assert.match(left[0].lastError ?? "", /Restricted parcel/);

  const tried = n.fetched.length;
  await n.advance();
  assert.equal(n.fetched.length, tried);
  // Still refused: it is left alone for another season.
  n.h.advanceClock(91 * DAY_MS);
  await n.advance();
  await n.advance();
  assert.equal(n.fetched.length, tried + 1);
  assert.equal((await n.status()).listDone, true);

  ok = true;
  n.h.advanceClock(91 * DAY_MS);
  await n.advance();
  assert.deepEqual(n.db.select().from(requests).all(), []);
  assert.equal(n.db.select().from(records).all().length, 2);
  assert.equal((await n.status()).prepared, 2);
});

test("with giveUp: false a record is waited for as long as it takes", async (t) => {
  const n = await pinal(t, {
    ids: ["1"],
    source: { giveUp: false },
    fetch: async () => restricted,
  });
  await n.advance();
  await wearOut(n);
  assert.equal(n.db.select().from(requests).get()?.gaveUpAt, null);
  assert.equal((await n.status()).listDone, false);
});

test("a site that is down is not given up like a record it refuses", async (t) => {
  const n = await pinal(t, { ids: ["1"], fetch: async () => broken });
  await n.advance();
  await wearOut(n);
  assert.equal(n.db.select().from(requests).get()?.gaveUpAt, null);
  assert.equal((await n.status()).listDone, false);
});

test("a day no longer fails once its last record was given up, and listed again it starts afresh", async (t) => {
  let ok = false;
  const n = await dated(
    t,
    { "2026-12-01": ["a", "b"] },
    { backfill: { startFrom: "2026-12-01", through: "2026-12-01" } },
    async (row) =>
      idOf(row) === "a" && !ok ? restricted : { ok: true, report: {} },
  );
  await n.advance();
  assert.equal((await n.status()).retries?.length, 1);
  await wearOut(n);
  const done = await n.status();
  assert.deepEqual(done.retries, []);
  assert.equal(done.error, undefined);
  assert.equal(n.db.$count(requests).sync(), 1);

  // The same run once more: the row must neither clash nor keep the day unlisted.
  ok = true;
  const saved = n.db.select().from(sources).get()!.progress;
  n.db
    .update(sources)
    .set({ progress: { ...saved, cursor: "2026-12-01" } })
    .run();
  await n.advance();
  assert.deepEqual(n.listed, ["2026-12-01", "2026-12-01"]);
  assert.deepEqual(n.db.select().from(requests).all(), []);
  assert.equal(n.db.select().from(records).all().length, 2);
});

test("a record that was given up stays so when the site is down on its next try, and is not forgotten", async (t) => {
  let answer: "refused" | "down" | "ok" = "refused";
  const n = await dated(
    t,
    { "2026-12-01": ["a"] },
    { backfill: { startFrom: "2026-12-01", through: "2026-12-01" } },
    async () =>
      answer === "refused"
        ? restricted
        : answer === "down"
          ? broken
          : { ok: true, report: {} },
  );
  await n.advance();
  await wearOut(n);
  answer = "down";
  n.h.advanceClock(91 * DAY_MS);
  await n.advance();
  const left = n.db.select().from(requests).get()!;
  assert.ok(left.gaveUpAt);
  assert.match(left.lastError ?? "", /HTTP 500/);
  answer = "ok";
  n.h.advanceClock(31 * DAY_MS);
  await n.advance();
  assert.deepEqual(n.db.select().from(requests).all(), []);
  assert.equal(n.db.select().from(records).all().length, 1);
});

test("a record that a join waits for is never given up", async (t) => {
  const joined: CountyPlan = {
    ...plan,
    datasets: Object.fromEntries(
      Object.entries(plan.datasets).map(([id, dataset]) => [
        id,
        { ...dataset, assemble: "join.js" },
      ]),
    ),
  };
  const n = await pinal(t, { ids: ["1"], fetch: async () => restricted });
  const advance = () => advanceSource(n.h, n.c, joined, "assessor");
  await advance();
  await wearOut({ h: n.h, advance });
  assert.ok(n.db.select().from(requests).get()!.attempts > 13);
  assert.equal(n.db.select().from(requests).get()!.gaveUpAt, null);
});

test("raising backfill.through also leaves the older records alone that were given up", async (t) => {
  const source = {
    backfill: { startFrom: "2026-12-02", through: "2026-12-01" },
  };
  const days = { "2026-12-02": ["b"], "2026-12-01": ["a"] };
  const n = await dated(t, days, source, async () => restricted);
  await n.advance();
  // One failed day a turn.
  await wearOut(n);
  await wearOut(n);
  assert.equal(n.db.$count(requests, isNotNull(requests.gaveUpAt)).sync(), 2);
  const own = structuredClone(n.c);
  own.sources!.assessor.backfill!.through = "2026-12-02";
  const before = n.fetched.length;
  n.h.advanceClock(91 * DAY_MS);
  n.cfg.counties.pinal = own;
  for (let i = 0; i < 2; i++)
    await advanceSource(n.h, own, datedPlan, "assessor");
  assert.deepEqual(n.fetched.slice(before), ["b"]);
});
