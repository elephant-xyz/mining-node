// What the node does not remember: how fast every part of it was. One small
// SQLite file with a row per minute (two days) and per hour (kept).
import { Context, Effect, Layer, Schema } from "effect";
import { mkdirSync } from "node:fs";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import {
  METRICS,
  type History as Answer,
  type Metric,
} from "../shared/contract.ts";
import { Env } from "./env.ts";

export const MINUTE = 60_000;
export const HOUR = 3_600_000;
const KEEP_MINUTES = 48 * HOUR;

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

export function openHistory(path: string) {
  const db = new DatabaseSync(path);
  db.exec(`
    PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL;
    CREATE TABLE IF NOT EXISTS minutes (metric TEXT, county TEXT, part TEXT, t INTEGER, v REAL, n INTEGER,
      PRIMARY KEY (metric, county, part, t)) WITHOUT ROWID;
    CREATE TABLE IF NOT EXISTS hours (metric TEXT, county TEXT, part TEXT, t INTEGER, v REAL, n INTEGER,
      PRIMARY KEY (metric, county, part, t)) WITHOUT ROWID;
    CREATE TABLE IF NOT EXISTS notes (key TEXT PRIMARY KEY, value TEXT) WITHOUT ROWID;
  `);
  const put = (table: string) =>
    db.prepare(
      `INSERT INTO ${table} VALUES (?, ?, ?, ?, ?, 1)
       ON CONFLICT DO UPDATE SET v = v + excluded.v, n = n + 1`,
    );
  const minute = put("minutes");
  const hour = put("hours");
  const forget = db.prepare("DELETE FROM minutes WHERE metric = ? AND t < ?");
  let forgotten = 0;

  return {
    close: () => db.close(),
    add(points: readonly Point[]) {
      const now = Date.now();
      db.exec("BEGIN");
      try {
        for (const {
          metric,
          county = "",
          part = "",
          value,
          at = now,
        } of points) {
          // Silence is stored as nothing, so quiet counties cost no rows.
          if (value === 0 && METRICS[metric] === "flow") continue;
          if (at > now - KEEP_MINUTES)
            minute.run(metric, county, part, at - (at % MINUTE), value);
          hour.run(metric, county, part, at - (at % HOUR), value);
        }
        if (now - forgotten > HOUR) {
          forgotten = now;
          for (const metric of Object.keys(METRICS))
            forget.run(metric, now - KEEP_MINUTES);
        }
        db.exec("COMMIT");
      } catch (e) {
        db.exec("ROLLBACK");
        throw e;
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
          `SELECT metric, county, part, (t - ?) / ? AS i, sum(v) AS v, sum(n) AS n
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
      const first = this.since();
      return {
        from: start,
        step,
        series: [...series]
          .map(([key, { v, n }]) => ({
            key,
            // A flow without a row means nothing happened, once we were watching.
            values: v.map((value, i) =>
              n[i] || (flow && first !== null && start + (i + 1) * step > first)
                ? value
                : null,
            ),
          }))
          .toSorted((a, b) => a.key.localeCompare(b.key)),
      };
    },
    /** The oldest hour anything is known about. */
    since(): number | null {
      return (
        db.prepare("SELECT min(t) AS t FROM hours").get() as {
          t: number | null;
        }
      ).t;
    },
    note(key: string): string | null {
      const row = db.prepare("SELECT value FROM notes WHERE key = ?").get(key);
      return (row?.value as string | undefined) ?? null;
    },
    setNote(key: string, value: string) {
      db.prepare("INSERT OR REPLACE INTO notes VALUES (?, ?)").run(key, value);
    },
  };
}
type Store = ReturnType<typeof openHistory>;

export class History extends Context.Service<
  History,
  {
    add(points: readonly Point[]): Effect.Effect<void, HistoryError>;
    ask(question: Question): Effect.Effect<Answer, HistoryError>;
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
        add: (points) => run((s) => s.add(points)),
        ask: (question) => run((s) => s.ask(question)),
        note: (key) => run((s) => s.note(key)),
        setNote: (key, value) => run((s) => s.setNote(key, value)),
      });
    }),
  );
}
