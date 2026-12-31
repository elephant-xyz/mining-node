import assert from "node:assert/strict";
import { appendFile, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { PublishGroup } from "../shared/contract.ts";
import { test } from "node:test";
import {
  eventsOfRun,
  eventsOfStatus,
  parseStatus,
  stepsOf,
  withoutWaiting,
  type Entry,
  type Status,
} from "../server/collect/publishing/facts.ts";
import {
  buildsEnd,
  doing,
  filesOf,
  groupsOf,
  parseCommands,
  slotsOf,
  type Files,
  type Known,
} from "../server/collect/publishing/phase.ts";
import { parseLooks, Upload } from "../server/collect/publishing/sent.ts";
import { linesOf } from "../server/collect/publishing/lines.ts";
import { HOUR, MINUTE, openHistory, type Finished } from "../server/history.ts";

const T = Date.parse("2026-12-24T22:00:00Z");

/** Rows of sys_journal: [name, start, end, result], in seconds after T. */
function journal(...steps: [string, number, number | null, unknown?][]) {
  const entries: Entry[] = [];
  for (const [name, start, end, result] of steps) {
    const at = (s: number) => new Date(T + s * 1000).toISOString();
    entries.push({
      index: entries.length,
      name,
      entry_type: "Command: Run",
      appended_at: at(start),
    });
    if (end !== null)
      entries.push({
        index: entries.length,
        entry_type: "Notification: Run",
        appended_at: at(end),
        entry_json: JSON.stringify({
          Notification: {
            Completion: {
              Run: {
                completion_id: 1,
                result: { Success: [...Buffer.from(JSON.stringify(result))] },
              },
            },
          },
        }),
      });
  }
  return stepsOf(entries);
}
const ready = (cid: string, records: number, rest = {}) => ({
  ok: true,
  action: "ready-to-upload",
  cid,
  records,
  changedCount: 10,
  ...rest,
});

test("a journal tells what was built, uploaded and proposed", () => {
  const steps = journal(
    ["", 0, 0, T],
    ["build-snapshot", 10, 610, ready("one", 100)],
    ["", 610, 610, T + 610_000],
    // It waited for hours and took in newer records before it went out.
    [
      "upload-artifacts",
      620,
      9000,
      {
        ok: true,
        mined: 5,
        update: ready("two", 120, { builtAt: T + 8000_000 }),
      },
    ],
    [
      "propose-pr",
      9001,
      9009,
      {
        ok: true,
        action: "proposed",
        pending: {
          pr: "https://github.com/o/r/pull/7",
          cid: "two",
          slotCount: 120,
          changedCount: 30,
          proposedAt: T,
        },
      },
    ],
  );
  assert.deepEqual(
    eventsOfRun("a/tax", steps).map((e) => [
      e.kind,
      e.cid,
      (e.at - T) / 1000,
      e.records,
      e.ms,
      e.url,
    ]),
    [
      ["built", "one", 610, 100, 600_000, null],
      ["built", "two", 8000, 120, null, null],
      ["uploaded", "two", 9000, 120, 8_380_000, null],
      ["proposed", "two", 9009, 120, 8000, "https://github.com/o/r/pull/7"],
    ],
  );
});

test("a failure has the same name in the journal and in the state", () => {
  const steps = journal(
    ["", 0, 0, T],
    [
      "build-snapshot",
      10,
      20,
      { ok: false, kind: "failed", error: "No space" },
    ],
    ["", 20, 20, T + 20_123],
  );
  const status = parseStatus(
    JSON.stringify({
      stage: "failed",
      pinCursor: 1,
      lastAttempt: T + 20_123,
      error: "No space",
    }),
  )!;
  const store = openHistory(":memory:");
  assert.equal(store.finish(eventsOfRun("a/tax", steps)).length, 1);
  assert.equal(store.finish(eventsOfStatus("a/tax", status)).length, 0);
  assert.equal(parseStatus("{}"), null);
});

test("finished steps are stored once, with all that is known", () => {
  const store = openHistory(":memory:");
  const step = {
    kind: "uploaded" as const,
    id: "a/tax",
    bytes: null,
    url: null,
    ms: null,
  };
  store.finish([{ ...step, cid: "one", at: T, records: 100 }]);
  const again = store.finish([
    { ...step, cid: "two", at: T + 500, records: 130 },
    { ...step, cid: "two", at: T + 400, records: 130, ms: 9, bytes: 8 },
    { ...step, id: "b/tax", cid: "two", at: T + 400, records: 5 },
  ]);
  assert.deepEqual(
    again.map((e) => [e.id, e.cid, e.before]),
    [
      ["a/tax", "two", 100],
      ["b/tax", "two", null],
    ],
  );
  const [first] = store.finished(T).filter((e) => e.id === "a/tax");
  assert.deepEqual(
    { ...first },
    {
      ...step,
      cid: "two",
      at: T + 400,
      records: 130,
      ms: 9,
      bytes: 8,
    },
  );
});

test("events from before the start leave other numbers unknown", () => {
  const store = openHistory(":memory:");
  const hour = Date.now() - (Date.now() % HOUR);
  store.add([
    { metric: "uploaded", value: 5, at: hour - 3 * HOUR },
    { metric: "done", value: 5, at: hour },
  ]);
  const { series } = store.ask({
    metrics: ["done"],
    by: "metric",
    from: hour - 60 * HOUR,
    to: hour,
  });
  assert.equal(series[0]!.values.at(-1), 5);
  assert.equal(series[0]!.values.at(-3), null);
});

test("waiting for others is not counted as work", () => {
  const upload = (id: string, start: number, end: number) =>
    eventsOfRun(
      id,
      journal(
        ["build-snapshot", 0, 1, ready(id, 1)],
        ["upload-artifacts", start, end, { ok: true }],
      ),
    )[1]!;
  const all = [upload("a", 10, 100), upload("b", 20, 160)];
  assert.deepEqual(
    withoutWaiting(all, all).map((e) => e.ms),
    [90_000, null],
  );
});

test("tells the parts of a build and an upload apart", () => {
  const at = (minutes: number) => T + minutes * MINUTE;
  const files: Files = {
    lockAt: null,
    outAt: at(-300),
    gathered: null,
    tablesAt: at(-290),
    carBytes: 1000,
    tableBytes: 100,
  };
  const commands = parseCommands(
    [
      "1 /x/.elephant-cli/2.19.0-ab serve --threads 18",
      "28613 /x/.elephant-cli/2.19.0-ab --json hash data/publish-shared/12103/county/group --no-output-zip",
      "28614 /x/.elephant-cli/2.19.0-ab --json upload data/publish-shared/06071/tax/out/a-tax.car --output-json y",
      "28615 /x/.elephant-cli/2.19.0-ab --json upload data/publish-shared/06071/county/out/tables --output-json y",
    ].join("\n"),
  );
  const list = { from: 0, to: 0 };
  const see = (
    steps: ReturnType<typeof journal>,
    changes: Partial<Files> = {},
    command = commands.get("none") ?? null,
    bytes: number | null = null,
  ) => {
    const sent = { bytes, speed: null };
    const d = doing(steps, T, { ...files, ...changes }, command, sent, list)!;
    return [
      d.phase,
      d.detail,
      (d.since - T) / MINUTE,
      d.progress?.done ?? null,
    ];
  };
  const build = journal(["build-snapshot", 0, null]);
  assert.deepEqual(see(build), ["queued", "Waits for a build slot", 0, null]);
  assert.deepEqual(see(build, { lockAt: T + 50 }), [
    "queued",
    "Getting ready to build",
    0,
    null,
  ]);
  const own = { lockAt: at(9), outAt: at(10), gathered: 11940 };
  assert.deepEqual(see(build, own), [
    "building",
    "Gathering 11,940 records",
    9,
    null,
  ]);
  assert.equal(
    see(build, own, commands.get("12103~county"))[1],
    "Hashing 11,940 records",
  );
  // The list is of the last build while the published file is made again.
  assert.equal(
    see(build, { ...own, outAt: at(8) }, commands.get("12103~county"))[1],
    "Hashing the records",
  );
  const tables = { ...own, tablesAt: at(12) };
  assert.deepEqual(see(build, tables), [
    "clearing",
    "Built, removing old files",
    12,
    null,
  ]);
  const upload = journal(
    ["build-snapshot", 0, 600, ready("one", 1)],
    ["upload-artifacts", 600, null],
  );
  assert.deepEqual(see(upload), [
    "upload-queued",
    "Waits for its upload",
    10,
    null,
  ]);
  assert.deepEqual(
    see(upload, { lockAt: at(11) }, commands.get("06071~tax"), 400),
    ["uploading", "Uploading the records", 11, 400],
  );
  assert.deepEqual(
    see(upload, { lockAt: at(11) }, commands.get("06071~county"), 40),
    ["uploading", "Uploading the tables", 11, 1040],
  );
  assert.deepEqual(
    doing(journal(["ingest-page:58102", 0, null]), T, null, null, null, {
      from: 57102,
      to: 60006,
    })!.progress,
    { done: 1000, total: 2904, unit: "records" },
  );
  // A clean-up between publishes is not a publish.
  assert.equal(
    doing(
      journal(
        ["fence-config:compact", 0, 1, {}],
        ["check-pending-pr", 1, null],
      ),
      T,
      null,
      null,
      null,
      list,
    ),
    null,
  );
});

test("counts an upload over many connections", () => {
  // As nettop prints it: the total of a process has no closed connections.
  const look = (first: Record<string, number>, second = 5) =>
    [
      ",bytes_out,",
      "2.28.0-7f87ac7c.32119,1,",
      ...Object.entries(first).map(
        ([port, n]) => `tcp4 10.0.0.2:${port}<->192.0.2.1:443,${n},`,
      ),
      "2.28.0-7f87ac7c.32489,1,",
      `tcp4 10.0.0.2:9<->192.0.2.1:443,${second},`,
      "",
    ].join("\n");
  const rounds = [
    look({ 1: 10, 2: 20 }) + look({ 1: 60, 2: 64 }),
    // Port 2 is closed and 3 is new; then 1 begins again on the same port.
    look({ 1: 64, 3: 8 }) + look({ 1: 2, 3: 30 }, 25),
  ].map(parseLooks);
  assert.deepEqual(
    rounds.map((r) => r.length),
    [2, 2],
  );
  const see = (pid: number, whole: boolean) => {
    const upload = new Upload(whole);
    return rounds.map((looks, i) => {
      for (const l of looks) upload.add(l.get(pid)!);
      upload.mark(T + i * 6000);
      return upload.sent;
    });
  };
  assert.deepEqual(see(32119, true), [
    { bytes: 124, speed: null },
    { bytes: 160, speed: 6 },
  ]);
  // Its start was not seen, so only its speed is known.
  assert.deepEqual(see(32489, false), [
    { bytes: null, speed: null },
    { bytes: null, speed: 20 / 6 },
  ]);
  const old = new Upload(true);
  for (const [minute, bytes] of [0, 600, 660, 780].entries()) {
    old.add(new Map([["a", bytes]]));
    old.mark(T + minute * MINUTE);
  }
  assert.deepEqual(old.sent, { bytes: 780, speed: 2 });
  // A look that misses a connection does not make it count twice.
  old.add(new Map());
  old.add(new Map([["a", 790]]));
  assert.equal(old.sent.bytes, 790);
  assert.deepEqual(parseLooks(""), []);
});

test("reads both kinds of schedules", () => {
  const iso = ({ last, next }: ReturnType<typeof slotsOf>) =>
    [last, next].map((t) => t && new Date(t).toISOString());
  assert.deepEqual(iso(slotsOf({ cron: "0 */6 * * *", timeZone: "UTC" }, T)), [
    "2026-12-24T18:00:00.000Z",
    "2026-12-25T00:00:00.000Z",
  ]);
  assert.deepEqual(
    iso(
      slotsOf(
        { weekday: "mon", runAt: "06:30", timeZone: "America/New_York" },
        T,
      ),
    ),
    ["2026-12-21T11:30:00.000Z", "2026-12-28T11:30:00.000Z"],
  );
  assert.deepEqual(slotsOf({ cron: "nonsense", timeZone: "UTC" }, T), {
    last: null,
    next: null,
  });
});

test("orders the queue and trusts GitHub about merges", () => {
  const schedule = { cron: "0 */6 * * *", timeZone: "UTC" };
  const done: Status = {
    stage: "published",
    pinCursor: 100,
    armedAt: 1,
    lastAttempt: T - HOUR,
    lastBuild: { cid: "b", slots: 150, at: T - 2 * HOUR, pinCursor: 100 },
  };
  const due = { ...done, lastAttempt: T - 5 * HOUR };
  const group = (id: string, status: Status, rest = {}): Known => ({
    key: id,
    id,
    county: id,
    countyTitle: id.toUpperCase(),
    group: "Tax",
    dryRun: false,
    paused: false,
    schedule,
    status,
    outputs: 130,
    doing: null,
    carBytes: 1,
    ...rest,
  });
  const pr = "https://github.com/o/r/pull/7";
  const pending = {
    pr,
    cid: "b",
    slotCount: 150,
    changedCount: 9,
    proposedAt: T - HOUR,
  };
  const known = [
    group("a", due),
    group("b", done, {
      doing: {
        phase: "building",
        detail: "Hashing 7 records",
        since: T,
        progress: null,
        speed: null,
        lane: null,
      },
    }),
    // It gave its slot to the next one, which waits for B alone.
    group("a2", done, {
      doing: {
        phase: "clearing",
        detail: "Built, removing old files",
        since: T,
        progress: null,
        speed: null,
        lane: null,
      },
    }),
    group("c", due),
    group("d", { ...due, stage: "failed", error: "No space", nextRetryAt: 5 }),
    group("e", { ...done, pending }, { outputs: 100 }),
    group("f", { ...done, pending: { ...pending, pr: pr + "8" } }),
    // Its file is compressed now, but was seen when it was built.
    group("g", done, { carBytes: null }),
    // Its retry is due, its schedule is not.
    group("h", { ...done, stage: "failed", nextRetryAt: T - 1 }),
    // Due, but its county has paused it.
    group("i", { ...due, stage: "failed", nextRetryAt: 5 }, { paused: true }),
  ];
  const see = (draining: boolean) =>
    groupsOf({
      known,
      cursor: "b",
      slots: 1,
      draining,
      pulls: new Map([
        [pr, { openedAt: T - HOUR, mergedAt: T - MINUTE, refused: false }],
      ]),
      finished: [step({ kind: "built", id: "g", cid: "b", bytes: 900 })],
      now: T,
    });
  const groups = see(false);
  assert.deepEqual(
    groups.map((g) => [g.id, g.phase, g.position, g.detail, g.published]),
    [
      ["a", "queued", 4, "Waits for its turn", 0],
      ["b", "building", null, "Hashing 7 records", 0],
      ["a2", "clearing", null, "Built, removing old files", 0],
      ["c", "queued", 1, "Waits for B, Tax", 0],
      ["d", "failed", 2, null, 0],
      ["e", "idle", null, null, 150],
      ["f", "review", null, null, 0],
      ["g", "waiting", null, null, 0],
      ["h", "failed", 3, null, 0],
      ["i", "paused", null, null, 0],
    ],
  );
  assert.deepEqual(
    [groups[4]!.error, groups[4]!.retryAt, groups[7]!.newRecords],
    ["No space", 5, 30],
  );
  assert.deepEqual(groups[5]!.last, { at: T - MINUTE, records: 150, url: pr });
  assert.equal(groups[6]!.pr!.number, 78);
  assert.equal(groups[7]!.car!.bytes, 900);
});

const step = (o: Partial<Finished>): Finished => ({
  at: T,
  id: "lake/tax",
  kind: "built",
  records: null,
  bytes: null,
  ms: null,
  url: null,
  cid: "a",
  ...o,
});

test("a file is one row, whatever has happened to it", () => {
  const files = filesOf([
    step({ kind: "proposed", at: T + 3, records: 9, url: "pr" }),
    step({ kind: "uploaded", at: T + 2, bytes: 70, ms: 20 }),
    step({ kind: "built", at: T + 1, records: 9, ms: 100 }),
    step({ kind: "failed", at: T + 4, cid: "" }),
    step({ kind: "failed", at: T + 5, cid: "" }),
    step({ kind: "built", at: T, cid: "b", ms: 80 }),
  ]);
  assert.deepEqual(
    files.map((f) => [f.kind, f.at - T, f.records, f.bytes, f.ms, f.url]),
    [
      ["failed", 5, null, null, null, null],
      ["failed", 4, null, null, null, null],
      ["proposed", 3, 9, 70, 120, "pr"],
      ["built", 0, null, null, 80, null],
    ],
  );
});

test("guesses when the line of builds ends", () => {
  const group = (id: string, phase: string, since: number | null = null) =>
    ({
      id,
      phase,
      since,
      newRecords: id === "empty" ? 0 : 5,
      position: 1,
    }) as PublishGroup;
  const finished = [
    step({ id: "a", ms: HOUR }),
    step({ id: "a", ms: 9 * HOUR }),
    step({ id: "b", ms: 2 * HOUR }),
    step({ id: "c", ms: 4 * HOUR }),
  ];
  const waiting = [
    group("a", "building", T - HOUR / 2),
    group("c", "queued"),
    // Never timed: it takes as long as the usual one.
    group("new", "queued"),
    group("empty", "queued"),
    group("b", "idle"),
  ];
  assert.equal(buildsEnd(waiting, finished, 1, T), T + 6.5 * HOUR);
  assert.equal(buildsEnd(waiting, finished, 2, T), T + 4 * HOUR);
  assert.equal(buildsEnd(waiting, finished, null, T), T + 4 * HOUR);
  // One that only deletes holds nobody up.
  const clearing = group("c", "clearing", T);
  assert.equal(
    buildsEnd([clearing, ...waiting], finished, 1, T),
    T + 6.5 * HOUR,
  );
  assert.equal(buildsEnd(waiting, [], 1, T), null);
  // Nobody runs out of memory over a limit that is no limit.
  assert.equal(buildsEnd(waiting, finished, 1e9, T), T + 4 * HOUR);
  // The last one is not always one of those in line.
  const long = [group("c", "building", T), group("a", "queued")];
  assert.equal(buildsEnd(long, finished, 2, T), T + 4 * HOUR);
  // Two run after the limit went down to one: the next waits for both.
  const both = [group("a", "building", T), ...long];
  assert.equal(buildsEnd(both, finished, 1, T), T + 5 * HOUR);
  // It failed and is in line again; the other has to wait before that.
  const again = group("c", "failed");
  const later = { ...group("b", "failed"), position: null };
  assert.equal(buildsEnd([again, later], finished, 1, T), T + 4 * HOUR);
  assert.equal(buildsEnd(waiting.slice(0, 1), finished, 1, T), null);
});

test("the records of a build are counted while their list grows, and anew for the next build", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "lines-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const path = join(dir, "inputs.tsv");
  assert.equal(await linesOf(path), null);
  await writeFile(path, "a.zip\t/a\nb.zi");
  assert.equal(await linesOf(path), 1);
  await appendFile(path, "p\t/b\nc.zip\t/c\n");
  assert.equal(await linesOf(path), 3);
  assert.equal(await linesOf(path), 3);
  await rm(path);
  await writeFile(path, "d.zip\t/d\n".repeat(20_000));
  assert.equal(await linesOf(path), 20_000);
});
