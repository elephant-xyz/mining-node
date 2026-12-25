// What a county's database says about its records. The tables hold millions of
// rows, so everything is counted once and then only what came after: a row
// keeps its number, and new ones get the next.
import type { DatabaseSync } from "node:sqlite";
import { groupKey } from "../../fleet.ts";
import { HOUR, MINUTE, type Point } from "../../history.ts";

/** Finished without anything to publish. */
export const ENDED = ["skipped", "rejected", "invalid", "errored"] as const;
export type Ended = Record<(typeof ENDED)[number], number>;

/** One transform's records. Whatever is not counted here still waits. */
export type Counts = Ended & {
  total: number;
  done: number;
  /** Failed, tried again later. */
  retrying: number;
  /** One record holds up the whole transform. */
  blocked: number;
};
/** Records that nobody has tried yet. */
export const waitingIn = (c: Counts) =>
  c.total -
  (c.done + c.skipped + c.rejected + c.invalid + c.errored + c.retrying);
/** The newest row of each table that has been counted. */
export type Rows = { steps: number; records: number; publications: number };

const NONE: Counts = {
  total: 0,
  done: 0,
  retrying: 0,
  blocked: 0,
  skipped: 0,
  rejected: 0,
  invalid: 0,
  errored: 0,
};
const consumer = "steps.config_commit = ? AND steps.consumer_id = ?";

const setStatus = (counts: Counts, status: string, n: number) => {
  if (status === "completed") counts.done = n;
  else if (status === "failed") counts.retrying = n;
  else if (status === "blocked") counts.blocked = n;
  else if (status === "skipped" || status === "rejected") counts[status] = n;
};

/** Everything, from the start: 100 ms for two million steps. */
export function countAll(db: DatabaseSync, commit: string) {
  const all = new Map<string, Counts>();
  // Both see the same moment, so later rows are neither missed nor counted twice.
  db.exec("BEGIN");
  let rows: Rows;
  try {
    rows = newest(db);
    for (const { c, status, n } of db
      .prepare(
        "SELECT consumer_id AS c, status, count(*) AS n FROM steps WHERE config_commit = ? GROUP BY 1, 2",
      )
      .iterate(commit) as Iterable<{ c: string; status: string; n: number }>) {
      if (!c.startsWith("transform:")) continue;
      const counts = all.get(c) ?? { ...NONE };
      counts.total += n;
      setStatus(counts, status, n);
      all.set(c, counts);
    }
  } finally {
    db.exec("COMMIT");
  }
  for (const [id, counts] of all)
    if (counts.rejected) explain(db, commit, id, counts, counts.rejected);
  return { all, rows };
}

/** Moves the newest `n` rejections to the kinds that their reasons tell. */
function explain(
  db: DatabaseSync,
  commit: string,
  id: string,
  counts: Counts,
  n: number,
) {
  // Records are taken in the order they came, so the newest rejected record is
  // nearly always the one rejected last. The next full count corrects the rest.
  const found = db
    .prepare(
      `SELECT count(*) FILTER (WHERE reason = 'VALIDATION_FAILED') AS invalid,
              count(*) FILTER (WHERE reason = 'RETRY_EXHAUSTED') AS errored
       FROM (SELECT reason FROM steps WHERE ${consumer} AND status = 'rejected'
             ORDER BY next_retry_at DESC, rowid DESC LIMIT ?)`,
    )
    .get(commit, id, n) as { invalid: number; errored: number };
  counts.invalid += found.invalid;
  counts.errored += found.errored;
  counts.rejected -= found.invalid + found.errored;
}

/** Counts again what has no row of its own: rejections, skips and retries. */
export function countEnded(
  db: DatabaseSync,
  commit: string,
  all: ReadonlyMap<string, Counts>,
): Map<string, Counts> {
  const statement = db.prepare(
    `SELECT status, count(*) AS n FROM steps WHERE ${consumer}
     AND status IN ('skipped', 'rejected', 'failed', 'blocked') GROUP BY 1`,
  );
  return new Map(
    [...all].map(([id, old]) => {
      const counts = { ...old, retrying: 0, blocked: 0, skipped: 0 };
      let rejected = 0;
      for (const { status, n } of statement.iterate(commit, id) as Iterable<{
        status: string;
        n: number;
      }>)
        if (status === "rejected") rejected = n;
        else setStatus(counts, status, n);
      const more = rejected - old.rejected - old.invalid - old.errored;
      if (more < 0) {
        // Some are done again, and nothing tells which.
        Object.assign(counts, { rejected, invalid: 0, errored: 0 });
        explain(db, commit, id, counts, rejected);
      } else if (more) {
        counts.rejected += more;
        explain(db, commit, id, counts, more);
      }
      return [id, counts];
    }),
  );
}

export function newest(db: DatabaseSync) {
  return db
    .prepare(
      `SELECT coalesce((SELECT max(rowid) FROM steps), 0) AS steps,
              coalesce((SELECT max(rowid) FROM records), 0) AS records,
              coalesce((SELECT max(rowid) FROM publications), 0) AS publications`,
    )
    .get() as Rows;
}

type Download = { source: string; at: number; n: number };
type Output = { id: string; group: string; at: number; n: number };

/** Records downloaded and transformed after `from`, by minute. */
export function rowsSince(db: DatabaseSync, from: Rows, to: Rows) {
  const downloads = db
    .prepare(
      `SELECT source_id AS source, registered_at / ${MINUTE} * ${MINUTE} AS at, count(*) AS n
       FROM records NOT INDEXED WHERE rowid > ? AND rowid <= ? AND kind = 'source' GROUP BY 1, 2`,
    )
    .all(from.records, to.records) as Download[];
  const outputs = db
    .prepare(
      // One made again on request is no new record.
      `SELECT 'transform:' || dataset_id || ':' || transform_id AS id, publication_group AS "group",
              recorded_at / ${MINUTE} * ${MINUTE} AS at, count(*) AS n
       FROM publications NOT INDEXED
       WHERE rowid > ? AND rowid <= ? AND lineage ->> 'redoRun' IS NULL GROUP BY 1, 2, 3`,
    )
    .all(from.publications, to.publications) as Output[];
  return { downloads, outputs };
}

/** What came in the last hour. New rows are at the end, so few are read. */
export function lastHour(db: DatabaseSync, to: Rows, now: number) {
  const older = (table: string, time: string, end: number) =>
    Number(
      db
        .prepare(
          `SELECT rowid AS id FROM ${table} NOT INDEXED
           WHERE rowid <= ? AND ${time} < ? ORDER BY rowid DESC LIMIT 1`,
        )
        .get(end, now - HOUR)?.id ?? 0,
    );
  const from = {
    steps: 0,
    records: older("records", "registered_at", to.records),
    publications: older("publications", "recorded_at", to.publications),
  };
  return rowsSince(db, from, to);
}

export function stepsSince(
  db: DatabaseSync,
  commit: string,
  from: Rows,
  to: Rows,
) {
  return db
    .prepare(
      `SELECT consumer_id AS id, count(*) AS n FROM steps NOT INDEXED
       WHERE rowid > ? AND rowid <= ? AND config_commit = ? AND kind = 'transform' GROUP BY 1`,
    )
    .all(from.steps, to.steps, commit) as { id: string; n: number }[];
}

export const downloadPoints = (county: string, rows: Download[]): Point[] =>
  rows.map(({ source, at, n }) => ({
    metric: "prepare",
    county,
    part: source,
    value: n,
    at,
  }));
export const outputPoints = (county: string, rows: Output[]): Point[] =>
  rows.map(({ group, at, n }) => ({
    metric: "done",
    county,
    part: groupKey(group),
    value: n,
    at,
  }));

/**
 * Rejections and skips between two counts. The database does not say quickly
 * when each happened, so after a pause they are spread evenly over it.
 */
export function endedPoints(
  county: string,
  part: string,
  before: Ended,
  after: Ended,
  from: number,
  to: number,
): Point[] {
  const step = to - from > 2 * HOUR ? HOUR : MINUTE;
  const slices = Math.max(1, Math.round((to - from) / step));
  return ENDED.flatMap((metric) => {
    const value = Math.max(0, after[metric] - before[metric]) / slices;
    return value
      ? Array.from({ length: slices }, (_, i) => ({
          metric,
          county,
          part,
          value,
          at: to - i * step,
        }))
      : [];
  });
}

/** What was there before the dashboard started to watch the county. */
type Done = Pick<Rows, "steps" | "records">;
export type Backfill = { before: number; next: Done; end: Done };

const CHUNK = 5000;
/** The next few milliseconds of it, or null when nothing is left. */
export function backfill(
  db: DatabaseSync,
  county: string,
  { before, next, end }: Backfill,
): { points: Point[]; rest: Backfill } | null {
  // Minutes are kept for two days; older ones only fill hours.
  const at = (time: string) =>
    `CASE WHEN ${time} > ${before - 47 * HOUR} THEN ${time} / ${MINUTE} * ${MINUTE} ELSE ${time} / ${HOUR} * ${HOUR} END`;
  if (next.records < end.records) {
    const to = Math.min(end.records, next.records + CHUNK);
    const rows = db
      .prepare(
        `SELECT source_id AS source, ${at("registered_at")} AS at, count(*) AS n FROM records NOT INDEXED
         WHERE rowid > ? AND rowid <= ? AND kind = 'source' GROUP BY 1, 2`,
      )
      .all(next.records, to) as Download[];
    return {
      points: downloadPoints(county, rows),
      rest: { before, next: { ...next, records: to }, end },
    };
  }
  if (next.steps < end.steps) {
    const to = Math.min(end.steps, next.steps + CHUNK);
    const time = "coalesce(completed_at, updated_at)";
    const rows = db
      .prepare(
        // Later ones were counted as they happened.
        `SELECT publication_group AS "group", ${at(time)} AS at, count(*) AS n,
           CASE WHEN status <> 'rejected' THEN status
             WHEN reason = 'VALIDATION_FAILED' THEN 'invalid'
             WHEN reason = 'RETRY_EXHAUSTED' THEN 'errored' ELSE 'rejected' END AS metric
         FROM steps NOT INDEXED WHERE rowid > ? AND rowid <= ? AND kind = 'transform'
           AND status IN ('completed', 'skipped', 'rejected') AND ${time} <= ? GROUP BY 1, 2, 4`,
      )
      .all(next.steps, to, before) as (Output & {
      metric: "completed" | keyof Ended;
    })[];
    return {
      points: rows.map(({ group, at, n, metric }) => ({
        metric: metric === "completed" ? "done" : metric,
        county,
        part: groupKey(group ?? ""),
        value: n,
        at,
      })),
      rest: { before, next: { ...next, steps: to }, end },
    };
  }
  return null;
}
