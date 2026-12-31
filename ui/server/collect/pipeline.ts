// The way of every record, from its source to a finished output, and the state
// of the node itself. Counts are kept here and moved on by what each county's
// database adds, so the numbers on the page move with the work.
import { Effect, Layer } from "effect";
import { ChildProcess, ChildProcessSpawner } from "effect/process";
import { readdirSync, statSync } from "node:fs";
import { join } from "node:path";
import type { DatabaseSync } from "node:sqlite";
import type { Metric, NodeState, StageTotal } from "../../shared/contract.ts";
import { Env } from "../env.ts";
import { Fleet, groupKey, type CountyInfo, type Plan } from "../fleet.ts";
import { History, HOUR, MINUTE, type Point } from "../history.ts";
import { Live } from "../live.ts";
import { Restate } from "../restate.ts";
import {
  backfill,
  countAll,
  countEnded,
  downloadPoints,
  ENDED,
  endedPoints,
  lastHour,
  newest,
  outputPoints,
  rowsSince,
  stepsSince,
  waitingIn,
  type Backfill,
  type Counts,
  type Rows,
} from "./pipeline/counts.ts";
import {
  readJoins,
  readSources,
  siteOf,
  type JoinFacts,
  type Pacer,
  type SourceFacts,
} from "./pipeline/facts.ts";
import {
  countyOf,
  healthOf,
  pacesOf,
  quiet,
  slowOf,
  type Paces,
} from "./pipeline/view.ts";

const FINISHED: Metric[] = ["done", ...ENDED];
/** Counts drift when somebody has records made again, so start over at times. */
const RECOUNT = 15 * MINUTE;

/** Up to where the history knows a county. Saved with it. */
type Mark = {
  commit: string;
  at: number;
  rows: Rows;
  counts: Record<string, Counts>;
};
type Track = {
  county: CountyInfo;
  plan: Plan;
  db: DatabaseSync;
  rows: Rows;
  counts: Map<string, Counts>;
  countedAt: number;
  endedAt: number;
  sources: Map<string, SourceFacts>;
  stored: Map<string, number>;
  joins: JoinFacts[];
  detailsAt: number;
  paces: Paces;
  switching: boolean;
  /** The history knows all of its past. */
  measured: boolean;
  /** When a data group last had nothing to do, or we began to look. */
  idleAt: Map<string, number>;
  /** For the history, written once a minute. */
  points: Point[];
};
type FleetStatus = {
  counties?: Record<string, string>;
  version?: string;
  update?: { version: string };
  draining?: boolean;
};
type CollectorStatus = { diskPressure?: { level?: NodeState["diskLevel"] } };

const minuteOf = (at: number) => at - (at % MINUTE);
/** "transform:parcels:tax" to the key of its data group. */
const groupsOf = (plan: Plan) =>
  new Map(
    Object.entries(plan.publications).flatMap(([group, ids]) =>
      ids.map((id) => [
        `transform:${plan.transforms[id]!.dataset}:${id}`,
        groupKey(group),
      ]),
    ),
  );

const collect = Effect.gen(function* () {
  const env = yield* Env;
  const live = yield* Live;
  const restate = yield* Restate;
  const fleet = yield* Fleet;
  const history = yield* History;
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;

  const tracks = new Map<string, Track>();
  const pacers = new Map<string, Pacer>();
  /** What the node says about each county. */
  let verdictOf = (_county: string): string | undefined => undefined;
  /** The last hour of the history, so that it is not asked again and again. */
  let recent: (Point & { county: string; part: string; at: number })[] = [];
  let writtenAt = 0;
  /** Every county was looked at once. */
  let complete = false;
  let downAt = 0;
  let day: { at: number; upload: number | null; publish: number | null } = {
    at: 0,
    upload: null,
    publish: null,
  };

  // ------------------------------------------------------------------ node

  /** The process that listens for work. Asked for once in its life. */
  let worker: { pid: number; startedAt: number } | undefined;
  let askedAt = 0;
  const print = (command: string, args: string[]) =>
    spawner
      .string(ChildProcess.make(command, args))
      .pipe(Effect.timeout("10 seconds"));
  const findWorker = Effect.gen(function* () {
    if (worker && isRunning(worker.pid)) return;
    if (!worker && Date.now() - askedAt < 5 * MINUTE) return;
    worker = undefined;
    askedAt = Date.now();
    const pid = Number(
      (yield* print(
        // The node's agent on a Mac does not have this folder in its PATH.
        process.platform === "darwin" ? "/usr/sbin/lsof" : "lsof",
        `-nP -t -sTCP:LISTEN -iTCP:${env.workerPort}`.split(" "),
      )).split("\n")[0],
    );
    const age = ageOf(yield* print("ps", ["-o", "etime=", "-p", `${pid}`]));
    if (pid && age !== null) worker = { pid, startedAt: Date.now() - age };
  }).pipe(Effect.ignore);

  let version: string | null = null;
  const node = Effect.gen(function* () {
    const id = yield* fleet.settings.pipe(
      Effect.map(({ shared }) => shared.nodeId),
      Effect.catch(() => Effect.succeed("")),
    );
    const up = yield* restate.nodeUp;
    if (up) yield* findWorker;
    else [worker, askedAt] = [undefined, 0];
    // Without the node its handlers would only wait.
    const [status, collector] = up
      ? yield* Effect.all(
          [
            Effect.result(
              restate.call<FleetStatus | null>(`HarvestFleet/${id}/status`),
            ),
            Effect.result(
              restate.call<CollectorStatus | null>(
                `GarbageCollector/${id}/status`,
              ),
            ),
          ],
          { concurrency: 2 },
        )
      : [];
    const restateUp =
      status !== undefined
        ? status._tag === "Success" || status.failure.status !== null
        : yield* restate.query("SELECT 1").pipe(
            Effect.as(true),
            Effect.catch(() => Effect.succeed(false)),
          );
    const answer = status?._tag === "Success" ? status.success : null;
    const disk = collector?._tag === "Success" ? collector.success : null;
    // While an update waits this is the version to come.
    if (answer?.version && !answer.draining) version = answer.version;
    // Until the update is done it says nothing about single counties.
    verdictOf = (county) =>
      answer?.draining ? "updating" : answer?.counties?.[county];
    yield* live.set("node", {
      id,
      version,
      up,
      restateUp,
      startedAt: worker?.startedAt ?? null,
      update: answer?.update ? { version: answer.update.version } : null,
      draining: answer?.draining ?? false,
      diskLevel: disk?.diskPressure?.level ?? null,
      dashboard: env.version,
      readOnly: env.readOnly,
    });
  });

  // -------------------------------------------------------------- counting

  /** Remembers what ended between two counts and shows the later one. */
  const settle = (t: Track, counts: Map<string, Counts>, now: number) => {
    for (const [id, group] of groupsOf(t.plan)) {
      const [before, after] = [t.counts.get(id), counts.get(id)];
      if (before && after)
        t.points.push(
          ...endedPoints(t.county.name, group, before, after, t.endedAt, now),
        );
    }
    t.counts = counts;
    t.endedAt = now;
  };

  /** Notes for the history what came between two looks. */
  const gather = (t: Track, from: Rows, to: Rows) => {
    const found = rowsSince(t.db, from, to);
    t.points.push(
      ...downloadPoints(t.county.name, found.downloads),
      ...outputPoints(t.county.name, found.outputs),
    );
    return found;
  };

  /** Whatever waits now gets time to start before anybody is alarmed. */
  const anew = (t: Track) => {
    for (const group of groupsOf(t.plan).values())
      t.idleAt.set(group, Date.now());
  };

  const load = Effect.fnUntraced(function* (
    county: CountyInfo,
    plan: Plan,
    db: DatabaseSync,
  ) {
    const now = Date.now();
    const { name, fips } = county;
    const { all, rows } = countAll(db, plan.configCommit);
    const t: Track = {
      county,
      plan,
      db,
      rows,
      counts: all,
      countedAt: now,
      endedAt: now,
      sources: new Map(),
      stored: new Map(),
      joins: [],
      detailsAt: 0,
      paces: { sources: new Map(), groups: new Map() },
      switching: false,
      measured: false,
      idleAt: new Map(),
      points: [],
    };
    const saved = yield* history.note(`pipeline:${fips}`);
    const mark = saved ? (JSON.parse(saved) as Mark) : null;
    if (!mark) {
      const end = { steps: rows.steps, records: rows.records };
      const todo: Backfill = {
        before: now,
        next: { steps: 0, records: 0 },
        end,
      };
      yield* history.setNote(`backfill:${fips}`, JSON.stringify(todo));
    } else if (mark.commit === plan.configCommit) {
      // The dashboard was away. Another version would have moved the counts.
      gather(t, mark.rows, rows);
      t.counts = new Map(Object.entries(mark.counts));
      t.endedAt = mark.at;
      settle(t, all, now);
    }
    anew(t);
    yield* seed(t, mark?.rows ?? rows);
    yield* readPaces(t, now);
    tracks.set(name, t);
    return t;
  });

  /** Adds the rows that came since the last look: a few dozen, so 1 ms. */
  const advance = (t: Track) => {
    const { db, plan, counts, stored } = t;
    const rows = newest(db);
    const { downloads, outputs } = gather(t, t.rows, rows);
    for (const { id, n } of stepsSince(db, plan.configCommit, t.rows, rows)) {
      const count = counts.get(id);
      if (count) count.total += n;
      // The first records of a transform.
      else t.countedAt = 0;
    }
    for (const { id, n } of outputs) {
      const count = counts.get(id);
      if (count) count.done += n;
    }
    for (const { source, n } of downloads)
      stored.set(source, (stored.get(source) ?? 0) + n);
    t.rows = rows;
    const groups = groupsOf(plan);
    const busy = new Set(
      [...groups].flatMap(([id, group]) => {
        const count = counts.get(id);
        return count && waitingIn(count) > 0 ? group : [];
      }),
    );
    for (const group of groups.values())
      if (!busy.has(group)) t.idleAt.set(group, Date.now());
  };

  const recount = (t: Track, now: number) => {
    const { db, plan } = t;
    if (now - t.countedAt < RECOUNT)
      return settle(t, countEnded(db, plan.configCommit, t.counts), now);
    advance(t);
    const { all, rows } = countAll(db, plan.configCommit);
    // Those that came since are in the count, but not yet in the history.
    gather(t, t.rows, rows);
    t.rows = rows;
    t.countedAt = now;
    settle(t, all, now);
  };

  const details = Effect.fnUntraced(function* (
    t: Track,
    now: number,
    up: boolean,
  ) {
    const { db, county, plan, stored } = t;
    const before = t.sources;
    t.sources = readSources(db, county, plan, now);
    t.joins = readJoins(db, plan.configCommit);
    for (const [id, { progress }] of t.sources) {
      const old = before.get(id)?.progress;
      const prepared = progress.prepared ?? 0;
      // The node saves its number once a minute, so ours is ahead of it,
      // unless the source was listed again.
      const same =
        old?.list === progress.list && (old?.prepared ?? 0) <= prepared;
      stored.set(id, same ? Math.max(prepared, stored.get(id) ?? 0) : prepared);
    }
    t.detailsAt = now;
    // Restate would keep the questions until the node is back.
    if (!up) return;
    yield* Effect.forEach(
      new Set(Object.keys(plan.sources).map((id) => siteOf(county, id))),
      (site) =>
        restate.call<Pacer | null>(`SitePacer/${site}/status`).pipe(
          Effect.map((pacer) => pacer && pacers.set(site, pacer)),
          Effect.ignore,
        ),
      { concurrency: 4, discard: true },
    );
  });

  // --------------------------------------------------------------- history

  const keep = (points: readonly Point[]) => {
    for (const { county = "", part = "", at = Date.now(), ...rest } of points)
      recent.push({ ...rest, county, part, at: minuteOf(at) });
  };
  /**
   * Takes a county's last hour from the history. While that still learns the
   * past, which can take minutes, the rows up to `end` say nearly the same:
   * only the rejections are missing.
   */
  const seed = Effect.fnUntraced(function* (t: Track, end: Rows) {
    const county = t.county.name;
    const todo = yield* history.note(`backfill:${t.county.fips}`);
    t.measured = !todo || todo === "null";
    recent = recent.filter((p) => p.county !== county);
    if (!t.measured) {
      const found = lastHour(t.db, end, Date.now());
      keep(downloadPoints(county, found.downloads));
      keep(outputPoints(county, found.outputs));
      return;
    }
    for (const metrics of [["prepare"], FINISHED] as Metric[][]) {
      const { from, step, series } = yield* history.ask({
        metrics,
        by: "part",
        county,
        from: minuteOf(Date.now()) - HOUR,
        to: Date.now(),
      });
      keep(
        series.flatMap(({ key, values }) =>
          values.map((value, i) => ({
            metric: metrics[0]!,
            county,
            part: key,
            value: value ?? 0,
            at: from + i * step,
          })),
        ),
      );
    }
  });

  const readPaces = Effect.fnUntraced(function* (t: Track, now: number) {
    if (!t.measured) return;
    const ask = (metrics: Metric[]) =>
      Effect.map(
        history.ask({
          metrics,
          by: "part",
          county: t.county.name,
          // Over 26 hours the answer comes from the short table of hours.
          from: now - 28 * HOUR,
          to: now,
        }),
        (answer) => pacesOf(answer, now),
      );
    t.paces = {
      sources: yield* ask(["prepare"]),
      groups: yield* ask(FINISHED),
    };
  });

  const write = Effect.fnUntraced(function* (now: number) {
    for (const t of tracks.values()) {
      const groups = groupsOf(t.plan);
      const waiting = Map.groupBy(t.counts, ([id]) => groups.get(id));
      const points = [
        ...t.points,
        ...[...waiting].flatMap(([part, counts]): Point[] =>
          part === undefined
            ? []
            : [
                {
                  metric: "waiting",
                  county: t.county.name,
                  part,
                  value: counts.reduce(
                    (n, [, c]) =>
                      n +
                      c.total -
                      c.done -
                      ENDED.reduce((sum, key) => sum + c[key], 0),
                    0,
                  ),
                  at: now,
                },
              ],
        ),
      ];
      yield* history.add(points, {
        key: `pipeline:${t.county.fips}`,
        value: JSON.stringify({
          commit: t.plan.configCommit,
          at: t.endedAt,
          rows: t.rows,
          counts: Object.fromEntries(t.counts),
        } satisfies Mark),
      });
      keep(t.points);
      t.points = [];
    }
    recent = recent.filter((p) => p.at >= minuteOf(now) - HOUR);
    writtenAt = now;
  });

  /** One small bite at a time, so nobody waits for the past. */
  const past = Effect.gen(function* () {
    for (const t of tracks.values()) {
      const key = `backfill:${t.county.fips}`;
      for (;;) {
        const saved = yield* history.note(key);
        const todo = saved && (JSON.parse(saved) as Backfill | null);
        if (!todo) break;
        const step = backfill(t.db, t.county.name, todo);
        yield* history.add(step?.points ?? [], {
          key,
          value: JSON.stringify(step?.rest ?? null),
        });
        if (step) yield* Effect.sleep("100 millis");
        else {
          yield* seed(t, t.rows);
          day.at = 0;
        }
      }
    }
  });

  // ---------------------------------------------------------------- totals

  const lastDay = Effect.fnUntraced(function* (now: number) {
    const ask = (metric: Metric) =>
      Effect.map(
        history.ask({
          metrics: [metric],
          by: "metric",
          from: now - 28 * HOUR,
          to: now,
        }),
        ({ from, step, series }) => {
          let sum = 0;
          for (const { values } of series)
            values.forEach((value, i) => {
              // The oldest hour counts for as much of it as is in the day.
              const end = from + (i + 1) * step;
              sum +=
                (value ?? 0) *
                Math.min(1, Math.max(0, end - (now - 24 * HOUR)) / step);
            });
          return Math.round(sum);
        },
      );
    for (const t of tracks.values()) {
      yield* readPaces(t, now);
      yield* Effect.yieldNow;
    }
    day = {
      at: now,
      upload: yield* ask("uploaded"),
      publish: yield* ask("published"),
    };
  });

  /** Sixty full minutes, oldest first. One not yet written would look empty. */
  const perMinute = (points: Iterable<{ at: number; value: number }>) => {
    const from = minuteOf(writtenAt || Date.now()) - HOUR;
    const spark: number[] = Array(60).fill(0);
    for (const { at, value } of points) {
      const i = (at - from) / MINUTE;
      if (i >= 0 && i < 60) spark[i]! += value;
    }
    return spark;
  };
  const sum = (values: readonly number[]) => values.reduce((a, b) => a + b, 0);

  const show = Effect.gen(function* () {
    const now = Date.now();
    const { counties } = yield* fleet.settings;
    const byPart = Map.groupBy(
      recent.filter((p) => p.metric !== "prepare"),
      (p) => `${p.county}/${p.part}`,
    );
    const work = join(env.data, "transform-work");
    const views = counties.map((county) => {
      if (!county.running)
        return quiet(county, { health: "stopped", note: null });
      const t = tracks.get(county.name);
      const verdict = verdictOf(county.name);
      if (!t || !t.detailsAt) {
        const state = healthOf(verdict);
        return quiet(
          county,
          state.health !== "ok" || !county.settings.dataGroups
            ? state
            : {
                health: "waiting",
                note: complete
                  ? "Its progress cannot be read now"
                  : "Counting its records…",
              },
        );
      }
      return countyOf(
        {
          ...t,
          county,
          pacers,
          verdict,
          active: attempts(join(work, county.fips, t.plan.configCommit), now),
          finished: new Map(
            [...groupsOf(t.plan).values()].map((key) => {
              const spark = perMinute(
                byPart.get(`${county.name}/${key}`) ?? [],
              );
              return [key, { ten: sum(spark.slice(-10)), hour: sum(spark) }];
            }),
          ),
        },
        now,
      );
    });

    const downloads = recent.filter((p) => p.metric === "prepare");
    const sources = views.flatMap((v) => v.sources);
    const transforms = views.flatMap((v) => v.groups.map((g) => g.transform));
    // A dry run builds files, but nothing waits to be sent.
    const groups = live.get("publishing")?.groups.filter((g) => !g.dryRun);
    const inPhase = (...phases: string[]) =>
      groups?.filter((g) => phases.includes(g.phase)).length ?? 0;
    const total = (
      spark: number[],
      rest: Pick<StageTotal, "waiting" | "active">,
    ): StageTotal => ({
      perMinute: complete ? Math.round(sum(spark.slice(-10))) / 10 : null,
      lastDay: null,
      ...rest,
      spark,
    });
    yield* live.set("pipeline", {
      at: now,
      totals: {
        prepare: total(perMinute(downloads), {
          waiting: complete
            ? sum(
                sources.map(
                  (s) =>
                    (s.total ?? s.done + s.unavailable) -
                    s.done -
                    s.unavailable,
                ),
              )
            : null,
          active: sum(sources.map((s) => s.active)),
        }),
        transform: total(perMinute([...byPart.values()].flat()), {
          waiting: complete
            ? sum(transforms.map((t) => t.waiting + t.retrying))
            : null,
          active: sum(transforms.map((t) => t.active)),
        }),
        upload: {
          perMinute: null,
          spark: [],
          lastDay: day.upload,
          waiting: groups ? sum(groups.map((g) => g.newRecords)) : null,
          active: inPhase("reading", "building", "uploading"),
        },
        publish: {
          perMinute: null,
          spark: [],
          lastDay: day.publish,
          // In a built file, but not in the version that Atlas shows.
          waiting: groups
            ? sum(
                groups.map((g) =>
                  Math.max(0, (g.car?.records ?? g.published) - g.published),
                ),
              )
            : null,
          active: inPhase("proposing", "review"),
        },
      },
      counties: views,
      unread: complete
        ? [...tracks.values()].filter((t) => !t.measured).length
        : 0,
      slow: complete
        ? slowOf(
            views.flatMap((view) => {
              const t = tracks.get(view.name);
              return t ? [{ view, paces: t.paces }] : [];
            }),
          )
        : [],
    });
  });

  /** Attempts under way, without those that a crash or a restart left behind. */
  const seen = new Map<string, Map<string, number>>();
  const attempts = (folder: string, now: number) => {
    const found = new Map<string, number>();
    for (const parent of list(folder))
      for (const kind of list(join(folder, parent))) {
        const path = join(folder, parent, kind);
        const old = seen.get(path);
        const starts = new Map(
          list(path).map((name) => [
            name,
            old?.get(name) ??
              statSync(join(path, name), { throwIfNoEntry: false })?.mtimeMs ??
              0,
          ]),
        );
        seen.set(path, starts);
        found.set(
          `${parent}/${kind}`,
          [...starts.values()].filter(
            (at) => at > Math.max(now - 10 * MINUTE, downAt),
          ).length,
        );
      }
    return found;
  };

  // ------------------------------------------------------------------ loop

  /** One county that cannot be read must not hide the others. */
  const alone = <A, R>(
    county: CountyInfo,
    work: Effect.Effect<A, unknown, R>,
  ) =>
    work.pipe(
      Effect.catchCause((cause) =>
        Effect.logWarning(`Cannot read ${county.name}`, cause),
      ),
      Effect.tap(() => Effect.yieldNow),
    );
  const follow = Effect.fnUntraced(function* (county: CountyInfo, up: boolean) {
    const known = tracks.get(county.name);
    const db = yield* fleet.db(county);
    const commit = yield* fleet.commit(county);
    const plan = up ? yield* fleet.plan(county) : known?.plan;
    // While its records move to another version no count is right.
    if (!db || !commit || plan?.configCommit !== commit) {
      if (known) known.switching = !!commit;
      return;
    }
    if (known?.plan.configCommit !== commit || known.db !== db)
      return yield* load(county, plan, db);
    const other = String(known.plan.dataGroups) !== String(plan.dataGroups);
    Object.assign(known, { county, plan, switching: false });
    if (other) {
      // A data group that comes back brings its records with it.
      known.countedAt = 0;
      anew(known);
    }
    advance(known);
    return known;
  });

  const tick = Effect.gen(function* () {
    const watched = yield* live.watched;
    const up = yield* restate.nodeUp;
    if (!up) downAt = Date.now();
    const running = yield* fleet.active;
    for (const name of tracks.keys())
      if (!running.some((c) => c.name === name)) tracks.delete(name);
    const ready: Track[] = [];
    for (const county of running) {
      const t = yield* alone(county, follow(county, up));
      if (!t) continue;
      ready.push(t);
      // The first count of a large county takes seconds: show those that are
      // done, and leave the page a moment to get them.
      if (complete || !(yield* live.watched)) continue;
      yield* alone(county, details(t, Date.now(), up));
      yield* show;
      yield* Effect.sleep("20 millis");
    }
    complete = true;
    const now = Date.now();
    // With somebody looking, one county after another; else all, but less.
    const oldest = (at: "endedAt" | "detailsAt", age: number) =>
      ready
        .toSorted((a, b) => a[at] - b[at])
        .filter((t, i) => now - t[at] > (watched && i === 0 ? 10_000 : age));
    for (const t of oldest("endedAt", 55_000))
      yield* alone(
        t.county,
        Effect.sync(() => recount(t, now)),
      );
    if (watched) {
      const stale = oldest("detailsAt", 90_000);
      // Somebody just came: first what is known, then what takes a second.
      if (stale.length > 1 && ready.every((t) => t.detailsAt)) yield* show;
      for (const t of stale) yield* alone(t.county, details(t, now, up));
    }
    if (minuteOf(now) > writtenAt) yield* write(now);
    if (watched) {
      if (now - day.at > 5 * MINUTE) yield* lastDay(now);
      yield* show;
    }
  });

  yield* Effect.forkScoped(
    live.poll("The node's state", node, { active: "8 seconds" }),
  );
  yield* Effect.forkScoped(
    live.poll("The pipeline", tick, {
      active: "2500 millis",
      idle: "1 minute",
    }),
  );
  yield* Effect.forkScoped(
    live.poll("The past", past, { active: "30 seconds", idle: "30 seconds" }),
  );
});

const isRunning = (pid: number) => {
  try {
    return process.kill(pid, 0);
  } catch {
    return false;
  }
};
/** Of "02-03:04:05", days and hours only when there are any. */
const ageOf = (etime: string) => {
  const m = /^\s*(?:(\d+)-)?(?:(\d+):)?(\d+):(\d+)\s*$/.exec(etime);
  if (!m) return null;
  const [days = 0, hours = 0, minutes = 0, seconds = 0] = m
    .slice(1)
    .map((part) => Number(part ?? 0));
  return (days * 24 + hours) * HOUR + minutes * MINUTE + seconds * 1000;
};

const list = (folder: string) => {
  try {
    return readdirSync(folder);
  } catch {
    return [];
  }
};

export const pipeline = Layer.effectDiscard(collect);
