import { test, type TestContext } from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fakePackage } from "./fake-publish.ts";
import { readConfig, settingsOf } from "../src/config.ts";
import {
  continues,
  miningWorker,
  type Completion,
  type FleetStatus,
  type Stage,
  type WorkerStatus,
} from "../src/mining-worker.ts";
import type { Cli } from "../src/mortgage-publish.ts";
import { publishSnapshot } from "../src/publish-run.ts";
import { day, holdBackfill, MAX_UNLISTED_DAYS } from "../src/schedule.ts";
import { listedZips, NO_ROOM, noRoom } from "./shared-input-harness.ts";

async function setup(t: TestContext, continuous = false) {
  const root = await mkdtemp(join(tmpdir(), "pipeline-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const pkg = await fakePackage(root);
  const c = {
    ...readConfig(
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root },
        counties: {
          duval: {
            enabled: true,
            owner: "studio",
            site: "clerk",
            hosts: ["clerk.example"],
            state: "FL",
            dataGroup: "Permit",
            prepare: {
              workflowZip: pkg.packagePath,
              sha256: pkg.sha256,
              transform: pkg,
              batchSize: 1,
            },
            backfill: { startFrom: "2026-02-02", through: "2026-02-01" },
            publish: { enabled: true, dryRun: false },
          },
        },
      }),
    ).counties.duval,
    county: "duval",
  };
  const fetched: string[] = [];
  const listed: string[][] = [];
  const releases: [number | string, string?][] = [];
  const portal = {
    foreign: false,
    merged: false,
    limited: null as Record<string, string | number | boolean> | null,
    badList: "",
    noLists: false,
    held: false,
    bad: "",
    missingZip: "",
    offline: false,
    full: false,
    releaseOffline: false,
    corrupt: false,
    aborted: false,
    wait: Promise.resolve(),
  };
  const hashes: string[][] = [];
  const uploads: string[] = [];
  const proposals: string[] = [];
  const cli: Cli = async (args) => {
    const flag = (key: string) => args[args.indexOf(key) + 1];
    if (args[1] === "list") {
      listed.push(args);
      const date = flag("--from");
      if (portal.noLists || date === portal.badList)
        throw Error("list timed out");
      await writeFile(
        flag("--output-jsonl"),
        [1, 2].map((i) => JSON.stringify(date + "-" + i)).join("\n"),
      );
      return { ok: true, report: { count: 2, portal_total: 2 } };
    }
    if (args[1] === "fetch") {
      if (portal.limited)
        return {
          ok: false,
          report: { error_kind: "rate_limited", ...portal.limited },
        };
      const row = JSON.parse(await readFile(flag("--input"), "utf8"));
      const id = row.parcel_id ?? row;
      if (id === portal.bad)
        return { ok: false, report: { error: "temporarily unavailable" } };
      if (id === portal.missingZip) return { ok: true, report: {} };
      await portal.wait;
      fetched.push(id);
      await writeFile(flag("--output-zip"), id);
      return { ok: true, report: {} };
    }
    if (args[0] === "transform") {
      if (portal.corrupt && flag("--input-zip").endsWith("0001.zip"))
        throw Error("corrupt ZIP");
      await writeFile(
        flag("--output-zip"),
        await readFile(flag("--input-zip")),
      );
      return { ok: true, report: {} };
    }
    if (args[0] === "validate") return { ok: true, report: {} };
    if (args[0] === "hash") {
      if (portal.offline) throw Error("disk offline");
      if (portal.full) return noRoom;
      hashes.push((await listedZips(args)).map(([name]) => name));
    } else if (args[0] === "export-tables") {
      await writeFile(
        flag("--atlas-page"),
        JSON.stringify({
          groups: { permit: { cid: "permit-" + hashes.at(-1)?.length } },
        }),
      );
    } else if (args[0] === "upload") uploads.push(args[1]);
    else throw Error("Unexpected command " + args[0]);
    return { ok: true, report: {} };
  };
  const completed: Completion[] = [];
  const attempt = new AbortController();
  const sends: { key?: string; parameter: { turn?: number } }[] = [];
  const live = {
    updating: false,
    fleet: null as FleetStatus | null,
    checks: 0,
  };
  const worker = miningWorker({
    root,
    check: continuous
      ? async (_, county, stage) => {
          live.checks++;
          return continues(live.fleet, county, stage);
        }
      : undefined,
    updating: () => live.updating,
    resolve: async () => {
      if (portal.releaseOffline) throw Error("offline");
      return { cli, version: "2.7.0" };
    },
    gate: () => ({
      acquire: async () => {
        if (portal.held && releases.length) throw Error("Site paused");
        return "permit";
      },
      release: async (_, status, retryAfter) => {
        releases.push([status, retryAfter]);
      },
      challenge: async () => {},
    }),
    atlas: {
      page: async () =>
        portal.foreign
          ? {
              county: "duval",
              state: "FL",
              fips: "12031",
              groups: { permit: { cid: "foreign", tables: "t", schema: "s" } },
            }
          : null,
      status: async () => (portal.merged ? "merged" : "open"),
      propose: async ({ content }) => {
        proposals.push(JSON.parse(content).groups.permit.cid);
        return "https://github.com/example/atlas/pull/1";
      },
    },
    verify: async () => {},
    publicationStorage: async () => ({
      limitUpload: (_car, upload) => {
        if (portal.aborted) attempt.abort();
        return upload();
      },
    }),
    done: (_, result) => completed.push(result),
  });
  const handlers = (
    worker as unknown as {
      object: Record<
        string,
        (ctx: unknown, input?: unknown) => Promise<WorkerStatus>
      >;
    }
  ).object;
  let now = Date.parse("2026-12-16T04:10:00Z");
  const state = new Map<string, unknown>();
  async function advance(stage: Stage, turn?: number) {
    const ctx = {
      key: c.county + "-" + stage,
      get: async (key: string) =>
        structuredClone(state.get(stage + key) ?? null),
      set: (key: string, value: unknown) =>
        state.set(stage + key, structuredClone(value)),
      date: { now: async () => now },
      run: async (_name: string, fn: () => Promise<unknown>) => fn(),
      request: () => ({ attemptCompletedSignal: attempt.signal }),
      genericSend: (call: (typeof sends)[number]) => void sends.push(call),
    };
    await handlers.advance(ctx, { c, stage, turn });
    return handlers.status(ctx);
  }
  return {
    c,
    advance,
    list(...ids: string[]) {
      delete c.backfill;
      c.prepare!.list = join(root, "parcels.csv");
      return writeFile(c.prepare!.list, ["parcel_id", ...ids, ""].join("\n"));
    },
    manualPublish: () =>
      publishSnapshot(
        root,
        c,
        async () => ({ cli, version: "2.7.0" }),
        async () => {},
        {
          page: async () => null,
          propose: async () => "https://github.com/example/atlas/pull/2",
        },
      ),
    hashes,
    uploads,
    proposals,
    portal,
    releases,
    fetched,
    listed,
    completed,
    sends,
    live,
    now: () => now,
    tick: (ms: number) => (now += ms),
    state,
  };
}

test("preparation drains successive batches before advancing the backfill day", async (t) => {
  const s = await setup(t);
  const first = await s.advance("prepare");
  assert.deepEqual(s.fetched, ["2026-02-02-1"]);
  assert.equal(first.cursor, "2026-02-02");
  assert.equal(s.completed.at(-1)?.again, true);
  assert.equal(s.completed.at(-1)?.fetched, true);
  for (let i = 0; i < 4; i++) await s.advance("prepare");
  assert.deepEqual(s.fetched, [
    "2026-02-02-1",
    "2026-02-02-2",
    "2026-02-01-1",
    "2026-02-01-2",
  ]);
  assert.equal(s.completed.at(-1)?.again, false);
});

test("a worker with more to do starts its next batch itself and reads the fleet's verdict every tenth batch", async (t) => {
  const s = await setup(t, true);
  await s.list(...Array.from({ length: 15 }, (_, i) => "p" + i));
  await s.advance("prepare");
  assert.equal(s.completed.length, 0);
  assert.equal(s.live.checks, 0);
  assert.deepEqual(
    s.sends.map((x) => [x.key, x.parameter.turn]),
    [["duval-prepare", 1]],
  );
  for (let turn = 1; turn < 9; turn++) await s.advance("prepare", turn);
  assert.equal(s.live.checks, 0);
  s.live.fleet = { counties: { duval: "cooldown" } };
  await s.advance("prepare", 9);
  assert.equal(s.live.checks, 1);
  assert.equal(s.completed.at(-1)?.again, true);
  assert.equal(s.sends.length, 9);

  // An update that waits for this batch does not wait for the tenth.
  s.live.updating = true;
  await s.advance("prepare", 1);
  assert.equal(s.live.checks, 1);
  assert.equal(s.completed.at(-1)?.again, true);
  assert.equal(s.sends.length, 9);
});

test("the fleet's last verdict decides which stages keep going", () => {
  const c = { county: "duval", enabled: true } as never;
  const fleet = (verdict: string): FleetStatus => ({
    counties: { duval: verdict },
    settings: { duval: settingsOf(c) },
  });
  // Until the first reconcile there is nothing to stop for.
  assert.equal(continues(null, c, "prepare"), true);
  assert.equal(continues({ draining: true }, c, "transform"), false);
  assert.equal(continues(fleet("assigned"), c, "prepare"), true);
  for (const verdict of ["challenge", "cooldown", "disk-pressure"]) {
    assert.equal(continues(fleet(verdict), c, "prepare"), false);
    assert.equal(continues(fleet(verdict), c, "transform"), true);
  }
  assert.equal(continues(fleet("disabled"), c, "transform"), false);
  assert.equal(continues({ counties: {} }, c, "publish"), false);
  // Changed settings hand the worker back so the next pass applies them.
  assert.equal(
    continues(
      { counties: { duval: "assigned" }, settings: { duval: "other" } },
      c,
      "prepare",
    ),
    false,
  );
});

test("both list and fetch use the site gate and a 429 pauses only preparation", async (t) => {
  const s = await setup(t);
  s.portal.limited = { retry_after_seconds: 120 };
  const paused = await s.advance("prepare");
  assert.deepEqual(s.releases, [
    [200, undefined],
    [429, "120"],
  ]);
  assert.ok(paused.blockedUntil);
  assert.equal(s.completed.at(-1)?.again, false);
  s.portal.limited = null;
  s.tick(119000);
  await s.advance("prepare");
  assert.equal(s.fetched.length, 0);
  s.tick(1000);
  const resumed = await s.advance("prepare");
  assert.deepEqual(s.fetched, ["2026-02-02-1"]);
  assert.equal(resumed.blockedUntil, undefined);
});

test("the daily recent window takes priority then returns to the current backfill batch", async (t) => {
  const s = await setup(t);
  await s.advance("prepare");
  s.c.recent = { timeZone: "UTC", runAt: "04:00", lookbackDays: 1 };
  for (let i = 0; i < 3; i++) await s.advance("prepare");
  assert.deepEqual(s.fetched, [
    "2026-02-02-1",
    "2026-12-15-1",
    "2026-12-15-2",
    "2026-02-02-2",
  ]);
  s.tick(86400000);
  await s.advance("prepare");
  assert.equal(s.fetched.at(-1), "2026-12-16-1");
});

test("validated output advances while the next fetch is still in flight", async (t) => {
  const s = await setup(t);
  await s.advance("prepare");
  const pause = Promise.withResolvers<void>();
  s.portal.wait = pause.promise;
  const preparing = s.advance("prepare");
  try {
    const status = await s.advance("transform");
    assert.equal(status?.validated, 1);
    assert.equal(s.fetched.length, 1);
  } finally {
    pause.resolve();
    await preparing;
  }
  assert.equal((await s.advance("transform")).validated, 2);
});

test("on the hour only validated records publish, and the next hour includes later validations", async (t) => {
  const s = await setup(t);
  await s.advance("publish");
  await s.advance("prepare");
  await s.advance("transform");
  await s.advance("prepare");
  s.tick(50 * 60000 - 1);
  await s.advance("publish");
  assert.equal(s.hashes.length, 0);
  s.tick(1);
  assert.equal((await s.advance("publish"))?.published, 1);
  assert.deepEqual(s.proposals, ["permit-1"]);
  assert.equal(s.uploads.length, 2);
  await s.advance("transform");
  await s.advance("publish");
  assert.equal(s.hashes.length, 1);
  s.tick(3600000);
  assert.equal((await s.advance("publish")).published, 2);
  assert.deepEqual(s.proposals, ["permit-1", "permit-2"]);
});

test("a failed hourly build releases the worker, backs off, then retries the same snapshot", async (t) => {
  const s = await setup(t);
  await s.advance("publish");
  await s.advance("prepare");
  await s.advance("transform");
  s.tick(3600000);
  s.portal.offline = true;
  const failed = await s.advance("publish");
  assert.ok(failed.error);
  assert.equal(s.completed.at(-1)?.stage, "publish");
  s.portal.offline = false;
  await s.advance("publish");
  assert.equal(s.proposals.length, 0);
  s.tick(s.c.retryMs);
  const retried = await s.advance("publish");
  assert.equal(retried.error, undefined);
  assert.equal(retried.published, 1);
});

test("a build refused for lack of space frees the worker and waits for the next hour", async (t) => {
  const s = await setup(t);
  await s.advance("publish");
  await s.advance("prepare");
  await s.advance("transform");
  s.tick(3600000);
  s.portal.full = true;
  const refused = await s.advance("publish");
  assert.equal(refused.error, "blocked: " + NO_ROOM);
  assert.equal(s.completed.at(-1)?.stage, "publish");
  s.portal.full = false;
  s.tick(s.c.retryMs);
  await s.advance("publish");
  assert.deepEqual(s.hashes, []);
  s.tick(3600000);
  const next = await s.advance("publish");
  assert.equal(next.error, undefined);
  assert.equal(next.published, 1);
});

test("an attempt that ended while it waited for its upload does not upload", async (t) => {
  const s = await setup(t);
  await s.advance("publish");
  await s.advance("prepare");
  await s.advance("transform");
  s.tick(50 * 60000);
  s.portal.aborted = true;
  await assert.rejects(s.advance("publish"), { name: "AbortError" });
  assert.deepEqual(s.uploads, []);
});

test("a bad record is retried without holding up later days or repeating good records", async (t) => {
  const s = await setup(t);
  s.portal.bad = "2026-02-02-1";
  for (let i = 0; i < 4; i++) await s.advance("prepare");
  assert.deepEqual(s.fetched, ["2026-02-02-2", "2026-02-01-1", "2026-02-01-2"]);
  s.portal.bad = "";
  s.tick(s.c.retryMs);
  const recovered = await s.advance("prepare");
  assert.equal(s.fetched.at(-1), "2026-02-02-1");
  assert.equal(recovered.prepared, 4);
  assert.equal(recovered.cursor, "2026-01-31");
});

test("a failed day whose retry is held lets the next day go first", async (t) => {
  const s = await setup(t);
  s.portal.bad = "2026-02-02-1";
  while ((await s.advance("prepare")).cursor === "2026-02-02");
  s.portal.bad = "";
  s.tick(s.c.retryMs);
  s.portal.limited = { retry_after_seconds: 1 };
  assert.ok((await s.advance("prepare")).blockedUntil);
  // The next day meets the closed gate and did not have its turn yet.
  s.portal.limited = { unasked: true };
  s.tick(s.c.retryMs);
  assert.ok((await s.advance("prepare")).blockedUntil);
  s.portal.limited = null;
  s.tick(s.c.retryMs);
  await s.advance("prepare");
  assert.deepEqual(s.fetched, ["2026-02-02-2", "2026-02-01-1"]);
});

test("a thrown CLI error on one ZIP leaves later records eligible", async (t) => {
  const s = await setup(t);
  await s.advance("prepare");
  await s.advance("prepare");
  s.portal.corrupt = true;
  const warn = t.mock.method(console, "warn", () => {});
  const failed = await s.advance("transform");
  assert.match(
    warn.mock.calls[0]?.arguments.join(" ") ?? "",
    /0001.zip.*corrupt ZIP/,
  );
  assert.doesNotMatch(JSON.stringify(failed), /corrupt ZIP/);
  assert.equal((await s.advance("transform")).validated, 1);
  s.portal.corrupt = false;
  assert.equal((await s.advance("transform")).validated, 2);
});

test("a refused site permit stops the batch without advancing past the held row", async (t) => {
  const s = await setup(t);
  s.portal.held = true;
  const held = await s.advance("prepare");
  assert.ok(held.blockedUntil);
  assert.equal(s.completed.at(-1)?.again, false);
  s.portal.held = false;
  s.tick(s.c.retryMs);
  await s.advance("prepare");
  assert.deepEqual(s.fetched, ["2026-02-02-1"]);
});

test("repeated bad days back off rather than using a permit every minute", async (t) => {
  const s = await setup(t);
  s.portal.bad = "2026-02-02-1";
  s.c.backfill!.through = s.c.backfill!.startFrom;
  await s.advance("prepare");
  await s.advance("prepare");
  s.tick(s.c.retryMs);
  await s.advance("prepare");
  s.tick(s.c.retryMs);
  await s.advance("prepare");
  assert.equal(s.releases.length, 4);
  s.c.recent = { timeZone: "UTC", runAt: "04:00", lookbackDays: 1 };
  await s.advance("prepare");
  assert.equal(s.fetched.at(-1), "2026-12-15-1");
});

test("an Atlas ownership block explains the hold and waits for the next schedule before hashing", async (t) => {
  const s = await setup(t);
  await s.advance("publish");
  await s.advance("prepare");
  await s.advance("transform");
  s.portal.foreign = true;
  s.tick(3600000);
  const blocked = await s.advance("publish");
  assert.match(blocked.error!, /allowReplace/);
  s.portal.foreign = false;
  s.tick(s.c.retryMs);
  await s.advance("publish");
  assert.equal(s.hashes.length, 0);
  s.tick(3600000);
  assert.equal((await s.advance("publish")).published, 1);
});

test("a failed release refresh keeps a previously verified CLI for continuous work", async (t) => {
  t.mock.timers.enable({ apis: ["Date"], now: 1000 });
  const s = await setup(t);
  await s.advance("prepare");
  t.mock.timers.tick(900000);
  s.portal.releaseOffline = true;
  assert.equal((await s.advance("transform")).validated, 1);
});

test("a date that cannot be listed backs off while other days continue", async (t) => {
  const s = await setup(t);
  s.portal.badList = "2026-02-02";
  const warn = t.mock.method(console, "warn", () => {});
  await s.advance("prepare");
  assert.match(
    warn.mock.calls[0]?.arguments.join(" ") ?? "",
    /2026-02-02.*list timed out/,
  );
  await s.advance("prepare");
  assert.deepEqual(s.fetched, ["2026-02-01-1"]);
  s.tick(s.c.retryMs);
  await s.advance("prepare");
  await s.advance("prepare");
  assert.equal(s.fetched.at(-1), "2026-02-01-2");
  s.portal.badList = "";
  s.tick(s.c.retryMs);
  await s.advance("prepare");
  assert.equal(s.fetched.length, 2);
  s.tick(s.c.retryMs);
  await s.advance("prepare");
  assert.equal(s.fetched.at(-1), "2026-02-02-1");
});

test("a site that cannot be listed holds the backfill, and one day that can lets it go on", async (t) => {
  const s = await setup(t);
  t.mock.method(console, "warn", () => {});
  s.c.backfill!.through = "2024-01-01";
  s.portal.noLists = true;
  for (let i = 0; i < 200; i++) {
    await s.advance("prepare");
    s.tick(1000);
  }
  const held = await s.advance("prepare");
  const oldest = day("2026-02-02", -MAX_UNLISTED_DAYS);
  assert.equal(held.cursor, oldest);
  assert.match(held.error ?? "", /in a row could not be listed/);
  assert.equal(s.completed.at(-1)?.again, false);
  // The newest days are still read while the older ones wait.
  s.portal.noLists = false;
  s.c.recent = { timeZone: "UTC", runAt: "04:00", lookbackDays: 1 };
  while (s.fetched.length < 2) await s.advance("prepare");
  // Once one of them can be listed, a failed day takes the next turn.
  assert.equal(s.fetched[0], "2026-12-15-1");
  assert.ok(s.fetched[1] > oldest && s.fetched[1] < "2026-02-03");
  while (!s.fetched.includes("2026-12-15-2")) await s.advance("prepare");
  delete s.c.recent;
  const listed = s.listed.length;
  for (let i = 0; i < 90; i++) await s.advance("prepare");
  const again = s.listed.slice(listed).map((a) => a[a.indexOf("--from") + 1]);
  assert.ok(
    again.some((date) => date < oldest),
    "older days go on",
  );
  assert.equal(new Set(s.fetched).size, s.fetched.length);
});

test("when a held site answers again, the other failed days do not wait for their back-off", async (t) => {
  const s = await setup(t);
  t.mock.method(console, "warn", () => {});
  s.c.backfill!.through = "2024-01-01";
  s.portal.noLists = true;
  // Two weeks, so that every day waits a whole day for its next turn.
  for (let i = 0; i < 14 * 24; i++) {
    for (let turn = 0; turn < 3; turn++) await s.advance("prepare");
    s.tick(3_600_000);
  }
  s.portal.noLists = false;
  s.c.prepare!.batchSize = 2;
  const oldest = day("2026-02-02", -MAX_UNLISTED_DAYS);
  while (!s.fetched.length) {
    s.tick(600_000);
    await s.advance("prepare");
  }
  // No time passes from here on.
  for (let i = 0; i < 2 * MAX_UNLISTED_DAYS; i++) await s.advance("prepare");
  const days = new Set(s.fetched.map((id) => id.slice(0, 10)));
  for (let i = 1; i <= MAX_UNLISTED_DAYS; i++)
    assert.ok(days.has(day(oldest, i)), day(oldest, i));
});

test("a day that always fails keeps its back-off while others work", async (t) => {
  const s = await setup(t);
  t.mock.method(console, "warn", () => {});
  s.c.backfill!.through = "2025-01-01";
  s.portal.badList = "2026-02-02";
  s.c.prepare!.batchSize = 2;
  for (let i = 0; i < 100; i++) await s.advance("prepare");
  const asked = s.listed.filter((a) => a.includes("2026-02-02")).length;
  assert.equal(asked, 1);
});

test("days that were listed never hold the backfill, however many records fail", async (t) => {
  const s = await setup(t);
  t.mock.method(console, "warn", () => {});
  s.c.backfill!.through = "2024-01-01";
  s.portal.limited = { error_kind: "failed", error: "no such document" };
  let status = await s.advance("prepare");
  for (let i = 0; i < 400; i++) status = await s.advance("prepare");
  assert.ok(status.cursor! < day("2026-02-02", -2 * MAX_UNLISTED_DAYS));
});

test("an earlier release's long list goes back to the backfill without losing a day", () => {
  const pass = "p";
  const retry = (date: string, run = `${date}-backfill-${pass}`) => ({
    date,
    run,
    due: 0,
    attempt: 1,
  });
  const cursor = "1910-02-04";
  const days = Array.from({ length: 42_682 }, (_, i) => day(cursor, i + 1));
  const newest = days.at(-1)!;
  const others = [
    retry(day(newest, 2)),
    retry("2020-05-05", "2020-05-05-recent-2020-05-06"),
    retry("2019-01-01", "2019-01-01-backfill-older"),
  ];
  const p = {
    cursor,
    pass,
    retries: [...days.map((d) => retry(d)), ...others],
  };
  assert.equal(holdBackfill(p), true);
  assert.equal(p.cursor, day(newest, -MAX_UNLISTED_DAYS));
  assert.deepEqual(p.retries, [
    ...days.slice(-MAX_UNLISTED_DAYS).map((d) => retry(d)),
    ...others,
  ]);
  // Nothing is left to do the second time.
  const before = structuredClone(p);
  assert.equal(holdBackfill(p), true);
  assert.deepEqual(p, before);
});

test("a drained backfill still reports outstanding retries between overdue dates", async (t) => {
  const s = await setup(t);
  for (const date of ["2026-02-02", "2026-02-01"]) {
    s.portal.badList = date;
    await s.advance("prepare");
  }
  s.tick(s.c.retryMs);
  s.portal.badList = "";
  s.c.prepare!.batchSize = 2;
  assert.ok((await s.advance("prepare")).error);
  assert.equal(s.completed.at(-1)?.again, true);
  assert.equal((await s.advance("prepare")).error, undefined);
  assert.equal(s.fetched.length, 4);
});

test("the hourly worker counts a manual publication merged between runs without rebuilding", async (t) => {
  const s = await setup(t);
  await s.advance("publish");
  await s.advance("prepare");
  await s.advance("transform");
  await s.manualPublish();
  s.portal.merged = true;
  s.tick(3600000);
  assert.equal((await s.advance("publish")).published, 1);
  assert.equal(s.hashes.length, 1);
  assert.deepEqual(s.proposals, []);
});

test("an HTTP-date Retry-After reaches the shared site pacer", async (t) => {
  const s = await setup(t);
  const date = "Wed, 16 Dec 2026 06:00:00 GMT";
  s.portal.limited = { retry_after: date };
  await s.advance("prepare");
  assert.deepEqual(s.releases.at(-1), [429, date]);
});

test("a list is fetched row by row without `prepare list`, and each row only once", async (t) => {
  const s = await setup(t);
  await s.list("001", "002", "003");
  s.portal.bad = "002";
  const first = await s.advance("prepare");
  assert.deepEqual(s.fetched, ["001"]);
  assert.equal(first.error, undefined);
  assert.equal(first.expected, 3);
  assert.equal(first.prepared, 1);
  assert.equal(s.completed.at(-1)?.again, true);
  for (let i = 0; i < 4; i++) await s.advance("prepare");
  assert.deepEqual(s.fetched, ["001", "003"]);
  const waiting = await s.advance("prepare");
  assert.equal(waiting.prepared, 2);
  assert.ok(waiting.error);
  assert.ok(!waiting.running);

  // The failed row is tried again by itself, then the list is finished.
  s.portal.bad = "";
  for (let i = 0; i < 3; i++) {
    s.tick(86400000);
    await s.advance("prepare");
  }
  assert.deepEqual(s.fetched, ["001", "003", "002"]);
  assert.equal(s.completed.at(-1)?.again, false);
  const finished = await s.advance("prepare");
  assert.equal(finished.prepared, 3);
  assert.ok(!finished.running && !finished.error);

  // An edited list fetches only its new rows.
  await s.list("001", "002", "004", "004");
  await s.advance("prepare");
  const edited = await s.advance("prepare");
  assert.equal(edited.expected, 3);
  assert.equal(edited.prepared, 3);
  assert.equal(edited.outsideList, 1);
  assert.deepEqual(s.fetched, ["001", "003", "002", "004"]);
  assert.deepEqual(s.listed, []);
  assert.equal((await s.advance("transform")).validated, 1);
});

test("an extended CSV counts earlier fetches before the first new batch completes", async (t) => {
  const s = await setup(t);
  await s.list("001", "002");
  await s.advance("prepare");
  await s.advance("prepare");
  await s.list("001", "002", "001", "003", "004");
  s.portal.limited = { retry_after_seconds: 30 };
  const limited = await s.advance("prepare");
  assert.equal(limited.expected, 4);
  assert.equal(limited.prepared, 2);
  assert.ok(limited.blockedUntil);
  s.tick(s.c.retryMs + 30000);
  s.portal.limited = null;
  assert.equal((await s.advance("prepare")).prepared, 3);
  assert.equal((await s.advance("prepare")).prepared, 4);
  assert.deepEqual(s.fetched, ["001", "002", "003", "004"]);
});

test("returning to a partial CSV skips both untried and failed rows delivered by another list", async (t) => {
  const s = await setup(t);
  const original = ["001", "002", "003"];
  await s.list(...original);
  s.portal.bad = "002";
  await s.advance("prepare");
  await s.advance("prepare");
  s.portal.bad = "";
  await s.list(...original, "004");
  s.c.prepare!.batchSize = 10;
  await s.advance("prepare");

  await s.list(...original);
  const reverted = await s.advance("prepare");
  assert.deepEqual(s.fetched, ["001", "002", "003", "004"]);
  assert.equal(reverted.prepared, 3);
  assert.equal(reverted.outsideList, 1);
  assert.equal((await s.advance("transform")).validated, 4);
});

test("an interrupted batch credits delivered rows even when another row still fails", async (t) => {
  const s = await setup(t);
  s.c.prepare!.batchSize = 3;
  await s.list("001", "002", "003", "004", "005");
  s.portal.missingZip = "003";
  assert.ok((await s.advance("prepare")).error);
  s.tick(s.c.retryMs);
  s.portal.missingZip = "";
  s.portal.bad = "005";
  const resumed = await s.advance("prepare");
  assert.ok(resumed.error);
  assert.equal(resumed.prepared, 4);
  assert.deepEqual(s.fetched, ["001", "002", "003", "004"]);
});

test("a failed list row cannot enter the date retry queue", async (t) => {
  const s = await setup(t);
  const backfill = s.c.backfill;
  await s.list("001", "002");
  s.portal.bad = "002";
  s.c.prepare!.batchSize = 2;
  assert.ok((await s.advance("prepare")).error);

  delete s.c.prepare!.list;
  s.c.backfill = backfill;
  s.tick(s.c.retryMs);
  const date = await s.advance("prepare");
  assert.equal(date.error, undefined);
  assert.equal(date.expected, undefined);
  assert.equal(date.cursor, "2026-02-01");
  assert.deepEqual(s.fetched, ["001", "2026-02-02-1", "2026-02-02-2"]);
});

test("switching to a CSV excludes previous date records even across a merge and a queued transform", async (t) => {
  const s = await setup(t);
  await s.advance("publish");
  await s.advance("prepare");
  await s.advance("transform");
  s.tick(3600000);
  await s.advance("publish");
  s.portal.merged = true;
  s.tick(3600000);
  await s.advance("publish");
  await s.advance("prepare");
  await s.advance("transform");
  await s.advance("prepare");

  await s.list("001", "002", "003");
  const first = await s.advance("prepare");
  assert.equal(first.prepared, 1);
  assert.equal(first.expected, 3);
  assert.equal(first.outsideList, 3);
  s.c.prepare!.batchSize = 10;
  assert.equal((await s.advance("transform")).validated, 4);
  assert.equal((await s.advance("prepare")).outsideList, 3);
});

test("a saved date retry survives an intervening CSV run", async (t) => {
  const s = await setup(t);
  const backfill = s.c.backfill!;
  backfill.through = backfill.startFrom;
  s.portal.badList = backfill.startFrom;
  assert.ok((await s.advance("prepare")).error);
  await s.list("001");
  assert.equal((await s.advance("prepare")).error, undefined);

  delete s.c.prepare!.list;
  s.c.backfill = backfill;
  s.portal.badList = "";
  s.tick(s.c.retryMs);
  await s.advance("prepare");
  assert.deepEqual(s.fetched, ["001", "2026-02-02-1"]);
});
