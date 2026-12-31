import { NodeServices } from "@effect/platform-node";
import { Effect, Fiber, Layer, Stream } from "effect";
import { TestClock } from "effect/testing";
import assert from "node:assert/strict";
import {
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";
import type { Metric } from "../shared/contract.ts";
import { pipeline } from "../server/collect/pipeline.ts";
import {
  countAll,
  countEnded,
  lastHour,
  newest,
  type Counts,
} from "../server/collect/pipeline/counts.ts";
import { readSources } from "../server/collect/pipeline/facts.ts";
import {
  countyOf,
  pacesOf,
  slowOf,
  type Facts,
  type Pace,
} from "../server/collect/pipeline/view.ts";
import { Env } from "../server/env.ts";
import { Fleet, type CountyInfo, type Plan } from "../server/fleet.ts";
import { History, HOUR, MINUTE } from "../server/history.ts";
import { Live } from "../server/live.ts";
import { Restate } from "../server/restate.ts";

const plan: Plan = {
  configCommit: "new",
  state: "AZ",
  county: "pinal",
  fips: "04021",
  dataGroups: ["County", "Sales History"],
  sources: {
    assessor: { mode: "direct", host: "app1.pinal.gov" },
    permits: { mode: "list", host: "permits.example.gov" },
  },
  datasets: {
    parcels: { sources: ["assessor"] },
    permits: { sources: ["permits"] },
  },
  transforms: {
    property: { dataset: "parcels" },
    extra: { dataset: "parcels" },
    sales: { dataset: "permits" },
  },
  publications: { County: ["property", "extra"], "Sales History": ["sales"] },
};
const county: CountyInfo = {
  name: "pinal",
  title: "Pinal, AZ",
  fips: "04021",
  running: true,
  settings: {
    state: "AZ",
    dataGroups: plan.dataGroups,
    sources: {
      assessor: {
        site: "pinal-county",
        list: "/lists/pinal.csv",
        pacing: { concurrency: 3, dailyCap: Number.MAX_SAFE_INTEGER },
      },
      permits: {
        backfill: { startFrom: "2024-01-11", through: "2024-01-01" },
        pacing: { dailyCap: 5 },
      },
    },
  },
};

/** A county database made by the node's own migrations. */
function database() {
  const db = new DatabaseSync(":memory:");
  const folder = new URL("../../migrations/", import.meta.url);
  for (const name of readdirSync(folder).toSorted())
    db.exec(readFileSync(new URL(`${name}/migration.sql`, folder), "utf8"));
  db.exec(
    `INSERT INTO sources VALUES ('assessor', 'new', '{"list":"list-1","expected":100,"prepared":3,"listDone":false,"retries":[]}')`,
  );
  let id = 0;
  const download = (at: number) => {
    const archive = `s-${++id}`;
    db.prepare(
      `INSERT INTO records (archive_id, kind, config_commit, source_id, run_id, record_key, location, sha256, bytes, registered_at)
       VALUES (?, 'source', 'new', 'assessor', 'list-1', ?, '', '', 0, ?)`,
    ).run(archive, archive, at);
    for (const transform of ["property", "extra"])
      db.prepare(
        `INSERT INTO steps (archive_id, config_commit, consumer_id, kind, dataset_id, transform_id, publication_group, status, attempts, updated_at)
         VALUES (?, 'new', 'transform:parcels:' || ?, 'transform', 'parcels', ?, 'County', 'ready', 0, ?)`,
      ).run(archive, transform, transform, at);
    return archive;
  };
  const end = (
    archive: string,
    transform: string,
    at: number,
    status = "completed",
    reason: string | null = null,
  ) => {
    db.prepare(
      `UPDATE steps SET status = ?, reason = ?, updated_at = ?, completed_at = iif(? = 'rejected', null, ?)
       WHERE archive_id = ? AND transform_id = ?`,
    ).run(status, reason, at, status, at, archive, transform);
    if (status === "completed")
      db.prepare(
        `INSERT INTO publications VALUES (?, '', 'County', 'new', 'new', ?, 'parcels', ?, '', '', '', '', 0, '{}', '', 1, '', ?)`,
      ).run(`${archive}/${transform}`, ++id, transform, at);
  };
  return { db, download, end };
}

/** The pipeline on a node that answers from here. */
const running = (own: string, db: DatabaseSync, planned = () => plan) => {
  const services = Layer.mergeAll(Live.layer, History.layer).pipe(
    Layer.provideMerge(
      Layer.mergeAll(
        Layer.succeed(
          Env,
          Env.of({ own, data: own, version: "test", readOnly: true } as never),
        ),
        Layer.succeed(
          Restate,
          Restate.of({
            nodeUp: Effect.succeed(true),
            query: () => Effect.succeed([]),
            call: (path: string) =>
              Effect.succeed(
                (path === "HarvestFleet/studio/status"
                  ? { version: "0.1.9", counties: { pinal: "running" } }
                  : path === "SitePacer/pinal-county/status"
                    ? {
                        next: 0,
                        day: Math.floor(Date.now() / 864e5),
                        count: 7,
                        gap: 250,
                      }
                    : null) as never,
              ),
          }),
        ),
        Layer.succeed(
          Fleet,
          Fleet.of({
            settings: Effect.succeed({
              shared: { nodeId: "studio" },
              counties: [
                county,
                { ...county, name: "wake", title: "Wake, NC", running: false },
              ],
            }),
            active: Effect.succeed([county]),
            plan: () => Effect.sync(planned),
            db: () => Effect.succeed(db),
            commit: () => Effect.succeed("new"),
          }),
        ),
      ),
    ),
  );
  return pipeline.pipe(
    Layer.provideMerge(services),
    Layer.provideMerge(Layer.merge(TestClock.layer(), NodeServices.layer)),
  );
};

test("counts every record once, across the past, the present and a restart", async () => {
  const own = mkdtempSync(join(tmpdir(), "pipeline-"));
  const { db, download, end } = database();
  /** Starts the dashboard, looks at it, and stops it. */
  const session = Effect.gen(function* () {
    const live = yield* Live;
    const history = yield* History;
    const viewer = yield* Effect.forkChild(Stream.runDrain(live.events(true)));
    for (let i = 0; i < 5; i++) yield* TestClock.adjust("20 seconds");
    const total = (metric: Metric) =>
      Effect.map(
        history.ask({
          metrics: [metric],
          by: "part",
          from: Date.now() - 100 * HOUR,
          to: Date.now(),
        }),
        ({ series }) =>
          series.map(({ key, values }) => [
            key,
            values.reduce((sum: number, v) => sum + (v ?? 0), 0),
          ]),
      );
    const flows = {
      prepare: yield* total("prepare"),
      done: yield* total("done"),
      rejected: yield* total("rejected"),
      invalid: yield* total("invalid"),
    };
    yield* Fiber.interrupt(viewer);
    return { flows, pipeline: live.get("pipeline")!, node: live.get("node") };
  });
  const run = () =>
    session.pipe(Effect.provide(running(own, db)), Effect.runPromise);

  try {
    const now = Date.now();
    const old = [3, 3, 2].map((days) => download(now - days * 24 * HOUR));
    end(old[0]!, "property", now - 70 * HOUR);
    end(old[1]!, "property", now - 5 * HOUR, "rejected", "NO_ADDRESS");
    end(old[2]!, "property", now - HOUR, "rejected", "VALIDATION_FAILED");
    const first = await run();
    assert.deepEqual(first.flows, {
      prepare: [["assessor", 3]],
      done: [["county", 1]],
      rejected: [["county", 1]],
      invalid: [["county", 1]],
    });
    const [pinal, wake] = first.pipeline.counties;
    assert.deepEqual(wake, {
      name: "wake",
      title: "Wake, NC",
      running: false,
      health: "stopped",
      note: null,
      etaAt: null,
      endless: [],
      sources: [],
      joins: [],
      groups: [],
    });
    assert.deepEqual(pinal!.groups[0]!.transform, {
      done: 1,
      skipped: 0,
      rejected: 1,
      invalid: 1,
      errored: 0,
      waiting: 3,
      retrying: 0,
      active: 0,
      upstream: 194,
      perMinute: 0,
      etaAt: null,
    });
    assert.deepEqual(pinal!.sources[0]!.pace, {
      concurrency: 3,
      gapMs: 250,
      dailyCap: null,
      today: null,
    });
    assert.deepEqual(first.node, {
      id: "studio",
      version: "0.1.9",
      up: true,
      restateUp: true,
      startedAt: null,
      update: null,
      draining: false,
      diskLevel: null,
      dashboard: "test",
      readOnly: true,
    });

    // While the dashboard is away the work goes on.
    const later = Date.now();
    end(download(later), "property", later);
    end(old[0]!, "extra", later, "rejected", "NO_ADDRESS");
    const second = await run();
    assert.deepEqual(second.flows, {
      prepare: [["assessor", 4]],
      done: [["county", 2]],
      rejected: [["county", 2]],
      invalid: [["county", 1]],
    });
    const again = await run();
    assert.deepEqual(again.flows, second.flows);
  } finally {
    rmSync(own, { recursive: true });
  }
});

test("the last hour is known before the past is read", () => {
  const { db, download, end } = database();
  const now = Date.now();
  for (const hours of [5, 2, 0.5, 0.1]) {
    const at = now - hours * HOUR;
    end(download(at), "property", at);
  }
  const { downloads, outputs } = lastHour(db, newest(db), now);
  assert.deepEqual(
    [downloads, outputs].map((rows) => rows.map((row) => row.n)),
    [
      [1, 1],
      [1, 1],
    ],
  );
});

test("a data group that comes back is counted again, without an alarm", async (t) => {
  const own = mkdtempSync(join(tmpdir(), "pipeline-"));
  t.after(() => rmSync(own, { recursive: true }));
  t.mock.timers.enable({ apis: ["Date"], now: Date.now() });
  const { db, download, end } = database();
  for (let i = 0; i < 3; i++)
    end(download(Date.now() - 5 * HOUR), "property", Date.now() - 4 * HOUR);
  const few = {
    ...plan,
    dataGroups: ["Sales History"],
    publications: { "Sales History": ["sales"] },
  };
  db.exec(
    `UPDATE sources SET progress = '{"list":"list-1","expected":3,"listDone":true}'`,
  );
  let now = plan;
  await Effect.gen(function* () {
    const live = yield* Live;
    yield* Effect.forkChild(Stream.runDrain(live.events(true)));
    const pass = Effect.gen(function* () {
      for (let i = 0; i < 12; i++) {
        t.mock.timers.tick(5_000);
        yield* TestClock.adjust("5 seconds");
      }
      const [pinal] = live.get("pipeline")!.counties;
      return {
        note: pinal!.note,
        all: pinal!.groups.map((g) => [
          g.name,
          g.transform.done,
          g.transform.waiting,
        ]),
      };
    });
    const both = [
      ["County", 3, 3],
      ["Sales History", 0, 0],
    ];
    assert.deepEqual(yield* pass, { note: null, all: both });
    now = few;
    assert.deepEqual((yield* pass).all, [["Sales History", 0, 0]]);
    // The node makes the steps anew, the finished ones finished.
    db.exec("UPDATE steps SET rowid = rowid + 100");
    now = plan;
    assert.deepEqual(yield* pass, { note: null, all: both });
    // Nobody takes them on.
    for (let i = 0; i < 10; i++) yield* pass;
    assert.equal(
      (yield* pass).note,
      "Nothing in County was transformed in the last hour",
    );
  }).pipe(Effect.provide(running(own, db, () => now)), Effect.runPromise);
});

test("tells when the work ends, what is paused and what needs a person", () => {
  const now = Date.parse("2026-12-25T10:00:00Z");
  const counts = (o: Partial<Counts>): Counts => ({
    total: 0,
    done: 0,
    retrying: 0,
    blocked: 0,
    skipped: 0,
    rejected: 0,
    invalid: 0,
    errored: 0,
    ...o,
  });
  const pace = (perMinute: number): Pace => ({
    perMinute,
    since: now - 20 * HOUR,
    last: now - HOUR,
  });
  const idle = {
    failedDates: 0,
    retrying: 0,
    unavailable: 0,
    stubborn: { names: [], error: null },
    lastTen: 0,
    lastHour: 0,
  };
  const facts: Facts = {
    county,
    plan,
    sources: new Map([
      [
        "assessor",
        {
          ...idle,
          progress: { list: "list-1", expected: 1000 },
          lastTen: 50,
          lastHour: 300,
          walk: null,
        },
      ],
      [
        "permits",
        {
          ...idle,
          progress: { cursor: "2024-01-05", pass: "initial" },
          lastTen: 20,
          // Three days in three hours, and five to go.
          walk: { date: "2024-01-08", at: now - 3 * HOUR },
        },
      ],
    ]),
    stored: new Map([
      ["assessor", 400],
      ["permits", 90],
    ]),
    joins: [],
    counts: new Map([
      ["transform:parcels:property", counts({ total: 400, done: 340 })],
      ["transform:parcels:extra", counts({ total: 400, done: 400 })],
      ["transform:permits:sales", counts({ total: 90, done: 90 })],
    ]),
    pacers: new Map(),
    active: new Map([["parcels/property", 4]]),
    finished: new Map([
      ["county", { ten: 100, hour: 420 }],
      ["sales_history", { ten: 100, hour: 6000 }],
    ]),
    idleAt: new Map(),
    // Longer work is estimated by the day, not by the last ten minutes.
    paces: {
      sources: new Map([
        ["assessor", pace(5)],
        ["permits", pace(2)],
      ]),
      groups: new Map([
        ["county", pace(7)],
        ["sales_history", pace(100)],
      ]),
    },
    switching: false,
    verdict: "running",
  };
  const seen = countyOf(facts, now);
  assert.deepEqual([seen.health, seen.note], ["ok", null]);
  assert.equal(seen.sources[0]!.etaAt, now + 2 * HOUR);
  assert.equal(seen.sources[1]!.etaAt, now + 5 * HOUR);
  assert.deepEqual(seen.sources[1]!.dates, {
    from: "2024-01-11",
    to: "2024-01-01",
    reached: "2024-01-06",
    failed: 0,
  });
  const [parcels, sales] = seen.groups.map((g) => g.transform);
  // 60 here and 600 downloads for two transforms, at 420 an hour.
  assert.equal(parcels!.upstream, 1200);
  assert.equal(parcels!.etaAt, now + 3 * HOUR);
  // Fast enough, so it ends with its source.
  assert.equal(sales!.etaAt, now + 5 * HOUR);
  assert.equal(seen.etaAt, now + 5 * HOUR);
  assert.deepEqual(seen.endless, []);

  // What the present speed ends within the hour needs no usual one.
  const quick = countyOf(
    {
      ...facts,
      paces: { ...facts.paces, sources: new Map() },
      sources: new Map([
        ["assessor", { ...facts.sources.get("assessor")!, lastTen: 200 }],
        [
          "permits",
          {
            ...idle,
            progress: { cursor: "2023-12-31", pass: "initial" },
            walk: null,
          },
        ],
      ]),
      finished: new Map([["county", { ten: 500, hour: 500 }]]),
    },
    now,
  );
  assert.deepEqual(
    [quick.sources[0]!.etaAt, quick.groups[0]!.transform.etaAt],
    // 600 at 20 a minute, and 1,260 at 50.
    [now + 30 * MINUTE, now + 30 * MINUTE],
  );

  // Through all dates: a few that fail change no total, but many hide it.
  const missing = (failedDates: number) =>
    countyOf(
      {
        ...facts,
        sources: new Map([
          [
            "permits",
            {
              ...idle,
              failedDates,
              progress: { cursor: "2023-12-31", pass: "initial" },
              walk: null,
            },
          ],
        ]),
      },
      now,
    ).groups[1]!.transform.upstream;
  assert.deepEqual([missing(1), missing(5)], [0, null]);

  // The county ends with the groups that can be told, and names the others.
  const partly = countyOf(
    {
      ...facts,
      paces: {
        ...facts.paces,
        sources: new Map([["permits", pace(2)]]),
      },
    },
    now,
  );
  assert.deepEqual(
    [partly.etaAt, partly.endless],
    [partly.groups[1]!.transform.etaAt, [partly.groups[0]!.name]],
  );
  assert.ok(partly.etaAt);

  // Without a speed for any source there is no end at all.
  const unknown = countyOf(
    { ...facts, paces: { ...facts.paces, sources: new Map() } },
    now,
  );
  assert.deepEqual(
    [unknown.etaAt, ...unknown.sources.map((s) => s.etaAt)],
    [null, null, null],
  );
  const moving = countyOf({ ...facts, switching: true }, now);
  assert.deepEqual(
    [moving.note, moving.etaAt, moving.sources[0]!.perMinute],
    ["Switching to a new configuration", null, null],
  );
  assert.equal(moving.groups[0]!.transform.perMinute, null);

  // What a source does not say itself comes from its county, then the node.
  const { sources, ...rest } = county.settings!;
  const paced = (settings: object, permits: object) =>
    countyOf(
      {
        ...facts,
        county: {
          ...county,
          settings: { ...rest, ...settings, sources: { ...sources, permits } },
        },
      },
      now,
    ).sources[1]!;
  const shared = { startFrom: "2025-02-01", through: "2025-01-01" };
  assert.equal(paced({}, {}).pace.concurrency, 2);
  assert.equal(paced({}, { login: {} }).pace.concurrency, 1);
  const inherited = paced({ backfill: shared, interactiveBrowser: true }, {});
  assert.equal(inherited.pace.concurrency, 1);
  assert.equal(inherited.dates?.from, "2025-02-01");
  const own = paced({ backfill: shared }, sources!.permits!);
  assert.equal(own.dates?.from, "2024-01-11");

  const day = Math.floor(now / 864e5);
  const capped = countyOf(
    {
      ...facts,
      pacers: new Map([["pinal~permits", { next: 0, day, count: 5 }]]),
    },
    now,
  );
  assert.equal(
    capped.sources[1]!.pausedUntil,
    Date.parse("2026-12-26T00:00:00Z"),
  );
  assert.deepEqual(
    [capped.health, capped.note, capped.etaAt],
    [
      "waiting",
      "Today's request limit for permits.example.gov is used up",
      // It goes on at midnight, and so does the estimate.
      Date.parse("2026-12-26T00:00:00Z"),
    ],
  );
  const slowed = facts.sources.get("assessor")!;
  const slow = (error?: string) =>
    countyOf(
      {
        ...facts,
        sources: new Map(facts.sources).set("assessor", {
          ...slowed,
          progress: {
            ...slowed.progress,
            blockedUntil: now + 15 * MINUTE,
            error,
          },
        }),
      },
      now,
    );
  assert.equal(slow().note, "app1.pinal.gov asked us to slow down");
  assert.equal(slow("assessor fetch failed: no script").health, "attention");
  assert.equal(slow("Waiting to retry failed preparation").health, "waiting");
  assert.equal(
    slow("assessor fetch failed: Error: Assignment changed").note,
    "Starting again with new settings",
  );
  // Every try fails, while another source is only paused.
  const failing = {
    ...facts,
    pacers: new Map([["pinal~permits", { next: 0, day, count: 5 }]]),
    active: new Map([["assessor/fetch", 1]]),
    sources: new Map(facts.sources).set("assessor", {
      ...slowed,
      lastHour: 0,
      retrying: 30,
    }),
  };
  assert.equal(
    countyOf(failing, now).note,
    "Nothing arrived from app1.pinal.gov in the last hour",
  );
  // New work gets a few minutes before its silence means something.
  const fresh = (minutes: number) =>
    countyOf(
      {
        ...facts,
        active: new Map(),
        finished: new Map(),
        idleAt: new Map([["county", now - minutes * MINUTE]]),
      },
      now,
    ).note;
  assert.equal(fresh(9), null);
  assert.equal(fresh(11), "Nothing in County was transformed in the last hour");
  assert.deepEqual(
    [countyOf({ ...facts, verdict: "owner mismatch" }, now)].map((c) => [
      c.health,
      c.note,
    ]),
    [["attention", "This county belongs to another node"]],
  );
});

test("takes the usual speed from the hours with work in the last day", () => {
  const now = Date.parse("2026-12-25T10:30:00Z");
  const from = Date.parse("2026-12-24T10:00:00Z");
  const hours = (o: Record<number, number>) =>
    Array.from({ length: 25 }, (_, i) => o[i] ?? null);
  const paces = pacesOf(
    {
      from,
      step: HOUR,
      series: [
        // Half of the first hour is older than a day.
        { key: "steady", values: hours({ 0: 1200, 10: 600, 24: 240 }) },
        { key: "new", values: hours({ 22: 300, 23: 300, 24: 150 }) },
        { key: "rare", values: hours({ 3: 900, 4: 900 }) },
      ],
    },
    now,
  );
  assert.deepEqual([...paces.keys()], ["steady", "new"]);
  assert.equal(paces.get("steady")!.perMinute, 1440 / (24 * 60));
  assert.equal(paces.get("new")!.perMinute, 5);
});

test("notices a stage that is far slower than usual", () => {
  const usual = (perMinute: number) => ({ perMinute, since: 0, last: 0 });
  const row = (perMinute: number, waiting: number) => ({
    view: {
      sources: [
        { id: "list", total: 9, done: 0, retrying: 0, perMinute: 90 },
      ].map((s) => ({ ...s, dates: null, complete: false, pausedUntil: null })),
      groups: [{ key: "tax", transform: { waiting, perMinute } }],
    } as never,
    paces: {
      sources: new Map([["list", usual(100)]]),
      groups: new Map([["tax", usual(100)]]),
    },
  });
  assert.deepEqual(slowOf([row(10, 50_000), row(30, 50_000)]), [
    { stage: "transform", perMinute: 40, usual: 200 },
  ]);
  assert.deepEqual(slowOf([row(10, 50_000), row(95, 50_000)]), []);
  // It has done almost everything there is.
  assert.deepEqual(slowOf([row(10, 40)]), []);
});

test("rejections that are done again leave the right kinds behind", () => {
  const { db } = database();
  db.exec("DELETE FROM steps");
  const step = db.prepare(
    `INSERT INTO steps (archive_id, config_commit, consumer_id, kind, dataset_id, transform_id, publication_group, status, attempts, updated_at, reason)
     VALUES (?, 'new', 'transform:parcels:property', 'transform', 'parcels', 'property', 'County', 'rejected', 1, 1, ?)`,
  );
  step.run("a", "VALIDATION_FAILED");
  step.run("b", "BAD");
  const { all } = countAll(db, "new");
  db.exec("UPDATE steps SET status = 'ready' WHERE archive_id = 'a'");
  const [now] = countEnded(db, "new", all).values();
  assert.deepEqual([now!.rejected, now!.invalid, now!.errored], [1, 0, 0]);
});

test("a join that waits only for failing downloads says so", () => {
  const { db } = database();
  const joined: Plan = {
    ...plan,
    sources: {
      assessor: { mode: "direct", host: "a.example.gov" },
      rolls: { mode: "direct", host: "b.example.gov" },
    },
    datasets: {
      parcels: { sources: ["assessor", "rolls"], assemble: "join.js" },
    },
    transforms: {
      property: { dataset: "parcels" },
      sales: { dataset: "parcels" },
    },
    publications: { County: ["property"], "Sales History": ["sales"] },
  };
  db.exec("DELETE FROM sources");
  const add = db.prepare("INSERT INTO sources VALUES (?, 'new', ?)");
  const list = { list: "list-1", expected: 100 };
  add.run("assessor", JSON.stringify({ ...list, prepared: 98 }));
  add.run("rolls", JSON.stringify({ ...list, prepared: 100, listDone: true }));
  const fail = db.prepare(
    `INSERT INTO requests (source_id, config_commit, run_id, record_index, record_key, row, attempts, next_retry_at, last_error)
     VALUES ('assessor', 'new', 'list-1', ?, 'r-hash', ?, ?, ?, 'HTTP 404')`,
  );
  const seen = (stored: number) => {
    const info = {
      ...county,
      settings: {
        state: "AZ",
        sources: { assessor: { list: "a.csv" }, rolls: { list: "b.csv" } },
      },
    };
    const { joins, note, health } = countyOf(
      {
        county: info,
        plan: joined,
        sources: readSources(db, info, joined, Date.now()),
        stored: new Map([
          ["assessor", stored],
          ["rolls", 100],
        ]),
        joins: [],
        counts: new Map(),
        pacers: new Map(),
        active: new Map([["assessor/fetch", 1]]),
        paces: { sources: new Map(), groups: new Map() },
        idleAt: new Map(),
        switching: false,
        finished: new Map(),
        verdict: "running",
      },
      Date.now(),
    );
    assert.deepEqual(joins[0]!.groups, ["County", "Sales History"]);
    return [health, note, joins[0]!.stuck, joins[0]!.error];
  };
  // Failed once or twice: it may work the next time.
  fail.run(1, '{"parcel_id":"12-3"}', 2, 9);
  fail.run(2, '{"parcel_id":"12-4"}', 1, 8);
  assert.deepEqual(seen(98), ["ok", null, null, null]);
  db.exec("UPDATE requests SET attempts = 7 WHERE record_index = 1");
  // Another record can still be downloaded.
  assert.deepEqual(seen(97).slice(2), [null, null]);
  const stuck =
    "County and Sales History wait for 2 downloads that keep failing";
  assert.deepEqual(seen(98), [
    "attention",
    stuck,
    stuck,
    "assessor cannot download 12-3 and 1 more: HTTP 404",
  ]);
});

test("follows other data groups within seconds", async (t) => {
  const root = mkdtempSync(join(tmpdir(), "fleet-"));
  t.after(() => rmSync(root, { recursive: true }));
  writeFileSync(join(root, "config.applied.json"), '{"nodeId":"studio"}');
  t.mock.timers.enable({ apis: ["Date"], now: 1e12 });
  let asked = 0;
  await Effect.gen(function* () {
    const fleet = yield* Fleet;
    const look = (dataGroups: string[]) =>
      fleet.plan({ ...county, settings: { state: "AZ", dataGroups } });
    yield* look(["County"]);
    t.mock.timers.tick(500_000);
    yield* look(["County"]);
    assert.equal(asked, 1);
    // The node may need a moment for its plan.
    assert.deepEqual((yield* look(["County", "Tax"]))!.dataGroups, [
      "County",
      "Tax",
    ]);
    assert.equal(asked, 2);
  }).pipe(
    Effect.provide(
      Fleet.layer.pipe(
        Layer.provide([
          Layer.succeed(
            Env,
            Env.of({ config: join(root, "config.yaml"), data: root } as never),
          ),
          Layer.mock(Restate, {
            call: () => {
              asked++;
              const dataGroups = asked === 1 ? ["County"] : ["County", "Tax"];
              return Effect.succeed({ plan: { ...plan, dataGroups } } as never);
            },
          }),
        ]),
      ),
    ),
    Effect.runPromise,
  );
});

test("counts records that were given up apart, also before the node knows any", () => {
  const { db } = database();
  db.exec("DELETE FROM requests; DELETE FROM sources");
  db.prepare("INSERT INTO sources VALUES ('assessor', 'new', ?)").run(
    JSON.stringify({ list: "list-1", expected: 10, listDone: true }),
  );
  const fail = db.prepare(
    `INSERT INTO requests (source_id, config_commit, run_id, record_index, record_key, row, attempts, next_retry_at, last_error)
     VALUES ('assessor', 'new', 'list-1', ?, 'r-hash', '{"parcel_id":"1"}', 13, 9, 'Restricted parcel')`,
  );
  for (const i of [1, 2, 3]) fail.run(i);
  db.exec("UPDATE requests SET gave_up_at = 5 WHERE record_index < 3");
  const read = () => {
    const facts = readSources(db, county, plan, Date.now()).get("assessor")!;
    return [facts.retrying, facts.unavailable];
  };
  assert.deepEqual(read(), [1, 2]);
  db.exec("DROP INDEX requests_given_up");
  db.exec("ALTER TABLE requests DROP COLUMN gave_up_at");
  assert.deepEqual(read(), [3, 0]);
});
