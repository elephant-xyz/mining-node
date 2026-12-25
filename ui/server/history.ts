// What the node does not remember: how fast every part of it was. One small
// SQLite file with a row per minute (two days) and per hour (400 days).
import { Context, Effect, Layer, Schema } from "effect";
import { mkdirSync } from "node:fs";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import {
  METRICS,
  type History as Answer,
  type Metric,
  type PublishEvent,
} from "../shared/contract.ts";
import { Env } from "./env.ts";

export const MINUTE = 60_000;
export const HOUR = 3_600_000;
const KEEP_MINUTES = 48 * HOUR;
/** The page shows a year. */
const KEEP_HOURS = 400 * 24 * HOUR;

export class HistoryError extends Schema.TaggedError<HistoryError>()(
  "HistoryError",
  { cause: Schema.Defect() },
) {}

export type Point = {
  metric: Metric;
  county?: string;
  part?: string;
  value: number;
  /** Defaults to now. */
  at?: number;
};

export type Question = {
  metrics: Metric[];
  /** One line per metric, county or part. */
  by: "metric" | "county" | "part";
  county?: string;
  part?: string;
  from: number;
  to: number;
};

/** A finished publish step. Its kind, group and file tell it from any other. */
export type Finished = Pick<
  PublishEvent,
  "at" | "id" | "kind" | "records" | "bytes" | "ms" | "url"
> & {
  /** The file's CID; for a failure, when it happened. */
  cid: string;
};

export function openHistory(path: string) {
  const db = new DatabaseSync(path);
  db.exec(`
    PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL;
    CREATE TABLE IF NOT EXISTS minutes (metric TEXT, county TEXT, part TEXT, t INTEGER, v REAL, n INTEGER,
      PRIMARY KEY (metric, county, part, t)) WITHOUT ROWID;
    CREATE TABLE IF NOT EXISTS hours (metric TEXT, county TEXT, part TEXT, t INTEGER, v REAL, n INTEGER,
      PRIMARY KEY (metric, county, part, t)) WITHOUT ROWID;
    CREATE TABLE IF NOT EXISTS notes (key TEXT PRIMARY KEY, value TEXT) WITHOUT ROWID;
    CREATE TABLE IF NOT EXISTS publishes (kind TEXT, id TEXT, cid TEXT, at INTEGER, records INTEGER, bytes INTEGER, ms INTEGER, url TEXT,
      PRIMARY KEY (kind, id, cid)) WITHOUT ROWID;
    CREATE INDEX IF NOT EXISTS publishes_at ON publishes (at);
  `);
  const put = (table: string) =>
    db.prepare(
      `INSERT INTO ${table} VALUES (?, ?, ?, ?, ?, 1)
       ON CONFLICT DO UPDATE SET v = v + excluded.v, n = n + 1`,
    );
  const minute = put("minutes");
  const hour = put("hours");
  // One metric at a time, so it need not read the whole table.
  const forget = (table: string) => {
    const old = db.prepare(`DELETE FROM ${table} WHERE metric = ? AND t < ?`);
    return (before: number) => {
      for (const metric of Object.keys(METRICS)) old.run(metric, before);
    };
  };
  const forgetMinutes = forget("minutes");
  const forgetHours = forget("hours");
  let forgotten = { minutes: 0, hours: 0 };
  // Looked up once: finding it reads the whole table.
  const oldest = db.prepare(
    "SELECT metric, min(t) AS t FROM hours GROUP BY metric",
  );
  const readFirst = () =>
    new Map(
      (oldest.all() as { metric: Metric; t: number }[]).map(({ metric, t }) => [
        metric,
        t,
      ]),
    );
  let first = readFirst();
  const forgetPublishes = db.prepare("DELETE FROM publishes WHERE at < ?");
  const setNote = db.prepare("INSERT OR REPLACE INTO notes VALUES (?, ?)");
  // The same step is seen from several sides: the earliest time is the true
  // one, and each side may know something the others do not.
  const publish = db.prepare(
    `INSERT INTO publishes VALUES (?, ?, ?, ?, ?, ?, ?, ?)
     ON CONFLICT DO UPDATE SET at = min(at, excluded.at), records = coalesce(records, excluded.records),
       bytes = coalesce(bytes, excluded.bytes), ms = coalesce(ms, excluded.ms), url = coalesce(url, excluded.url)
     WHERE excluded.at < at OR records IS NULL OR bytes IS NULL OR ms IS NULL OR url IS NULL`,
  );
  const published = db.prepare(
    "SELECT 1 FROM publishes WHERE kind = ? AND id = ? AND cid = ?",
  );
  const before = db.prepare(
    `SELECT records FROM publishes WHERE kind = ? AND id = ? AND at < ? AND records IS NOT NULL
     ORDER BY at DESC LIMIT 1`,
  );

  /** All of it is stored, or nothing. */
  const together = <A>(work: () => A) => {
    db.exec("BEGIN");
    try {
      const result = work();
      db.exec("COMMIT");
      return result;
    } catch (e) {
      db.exec("ROLLBACK");
      throw e;
    }
  };
  const store = (points: readonly Point[]) => {
    const now = Date.now();
    for (const { metric, county = "", part = "", value, at = now } of points) {
      // Silence is stored as nothing, so quiet counties cost no rows.
      if (value === 0 && METRICS[metric] === "flow") continue;
      if (at > now - KEEP_MINUTES)
        minute.run(metric, county, part, at - (at % MINUTE), value);
      const t = at - (at % HOUR);
      hour.run(metric, county, part, t, value);
      if (t < (first.get(metric) ?? Infinity)) first.set(metric, t);
    }
  };

  return {
    close: () => db.close(),
    /** The note says how far the points go, so a crash cannot repeat them. */
    add(points: readonly Point[], note?: { key: string; value: string }) {
      const now = Date.now();
      together(() => {
        store(points);
        if (note) setNote.run(note.key, note.value);
      });
      if (now - forgotten.minutes > HOUR) {
        forgetMinutes(now - KEEP_MINUTES);
        forgotten.minutes = now;
      }
      if (now - forgotten.hours > 24 * HOUR) {
        forgetHours(now - KEEP_HOURS);
        forgetPublishes.run(now - KEEP_HOURS);
        first = readFirst();
        forgotten.hours = now;
      }
    },
    ask({ metrics, by, county, part, from, to }: Question): Answer {
      const span = to - from;
      const recent = from >= Date.now() - KEEP_MINUTES;
      const base = recent && span <= 26 * HOUR ? MINUTE : HOUR;
      // About 300 points at most, on round steps.
      const step =
        base *
        ([1, 5, 10, 15, 30, 60, 180, 360, 720, 1440].find(
          (m) => span / (base * m) <= 300,
        ) ?? 1440);
      const start = from - (from % step);
      const length = Math.floor((to - start) / step) + 1;
      const series = new Map<string, { v: number[]; n: number[] }>();
      const rows = db
        .prepare(
          // Parts are added up; the samples of one part are averaged.
          `SELECT metric, county, part, CAST((t - ?) / ? AS INTEGER) AS i, sum(v) AS v, sum(n) AS n
           FROM ${base === MINUTE ? "minutes" : "hours"}
           WHERE metric IN (${metrics.map(() => "?").join()}) AND t >= ? AND t <= ?
             ${county === undefined ? "" : "AND county = ?"} ${part === undefined ? "" : "AND part = ?"}
           GROUP BY 1, 2, 3, 4`,
        )
        .all(
          start,
          step,
          ...metrics,
          start,
          to,
          ...(county === undefined ? [] : [county]),
          ...(part === undefined ? [] : [part]),
        ) as {
        metric: Metric;
        county: string;
        part: string;
        i: number;
        v: number;
        n: number;
      }[];
      for (const row of rows) {
        const key = row[by];
        let line = series.get(key);
        if (!line) {
          line = { v: Array(length).fill(0), n: Array(length).fill(0) };
          series.set(key, line);
        }
        const flow = METRICS[row.metric] === "flow";
        line.v[row.i]! += flow ? row.v : row.v / row.n;
        line.n[row.i]! += 1;
      }
      const flow = metrics.every((m) => METRICS[m] === "flow");
      const known = this.since(metrics);
      return {
        from: start,
        step,
        series: [...series]
          .map(([key, { v, n }]) => ({
            key,
            // A flow without a row means nothing happened, once we were watching.
            values: v.map((value, i) =>
              n[i] || (flow && known !== null && start + (i + 1) * step > known)
                ? value
                : null,
            ),
          }))
          .toSorted((a, b) => a.key.localeCompare(b.key)),
      };
    },
    /** The oldest hour anything is known about these metrics. */
    since(metrics: readonly Metric[]): number | null {
      const t = Math.min(...metrics.map((m) => first.get(m) ?? Infinity));
      return t === Infinity ? null : t;
    },
    /**
     * Stores finished steps, each once however often it is told, together
     * with what the new ones add. `before` is how many records the group's
     * previous file had. Answers with the new ones.
     */
    finish<E extends Finished>(
      events: readonly E[],
      pointsOf: (event: E & { before: number | null }) => Point[] = () => [],
    ) {
      return together(() => {
        const fresh: (E & { before: number | null })[] = [];
        for (const event of events) {
          const { kind, id, cid, at, records, bytes, ms, url } = event;
          if (!published.get(kind, id, cid))
            fresh.push({
              ...event,
              before:
                (before.get(kind, id, at)?.records as number | undefined) ??
                null,
            });
          publish.run(kind, id, cid, at, records, bytes, ms, url);
        }
        store(fresh.flatMap(pointsOf));
        return fresh;
      });
    },
    /** Finished steps since then, newest first. */
    finished(since: number) {
      return db
        .prepare("SELECT * FROM publishes WHERE at >= ? ORDER BY at DESC, kind")
        .all(since) as Finished[];
    },
    note(key: string): string | null {
      const row = db.prepare("SELECT value FROM notes WHERE key = ?").get(key);
      return (row?.value as string | undefined) ?? null;
    },
    setNote(key: string, value: string) {
      setNote.run(key, value);
    },
  };
}
type Store = ReturnType<typeof openHistory>;

export class History extends Context.Service<
  History,
  {
    /** Points, and a note that is stored only together with them. */
    add(
      points: readonly Point[],
      note?: { key: string; value: string },
    ): Effect.Effect<void, HistoryError>;
    ask(question: Question): Effect.Effect<Answer, HistoryError>;
    finish<E extends Finished>(
      events: readonly E[],
      pointsOf: (event: E & { before: number | null }) => Point[],
    ): Effect.Effect<unknown, HistoryError>;
    finished(since: number): Effect.Effect<Finished[], HistoryError>;
    /** Small facts that must survive a restart, such as a finished backfill. */
    note(key: string): Effect.Effect<string | null, HistoryError>;
    setNote(key: string, value: string): Effect.Effect<void, HistoryError>;
  }
>()("dashboard/History") {
  static readonly layer = Layer.effect(
    History,
    Effect.gen(function* () {
      const env = yield* Env;
      const store = yield* Effect.acquireRelease(
        Effect.sync(() => {
          mkdirSync(env.own, { recursive: true, mode: 0o700 });
          return openHistory(join(env.own, "history.sqlite"));
        }),
        (s) => Effect.sync(() => s.close()),
      );
      const run = <A>(f: (s: Store) => A) =>
        Effect.try({
          try: () => f(store),
          catch: (cause) => new HistoryError({ cause }),
        });
      return History.of({
        add: (points, note) => run((s) => s.add(points, note)),
        ask: (question) => run((s) => s.ask(question)),
        finish: (events, pointsOf) => run((s) => s.finish(events, pointsOf)),
        finished: (since) => run((s) => s.finished(since)),
        note: (key) => run((s) => s.note(key)),
        setNote: (key, value) => run((s) => s.setNote(key, value)),
      });
    }),
  );
}
