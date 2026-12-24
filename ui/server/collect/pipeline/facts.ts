// The slower facts about a running county: where each source stands, how fast
// it was, and the joins.
import type { DatabaseSync } from "node:sqlite";
import type { CountyInfo, Plan } from "../../fleet.ts";
import { HOUR, MINUTE } from "../../history.ts";

/** What the node keeps about a source, as far as it is shown. */
export type Progress = {
  list?: string;
  expected?: number;
  prepared?: number;
  listDone?: boolean;
  bulkDone?: boolean;
  /** The next date of the walk back. */
  cursor?: string;
  pass?: string;
  recent?: object;
  lastRecent?: string;
  blockedUntil?: number;
  error?: string;
};
export type SourceFacts = {
  progress: Progress;
  /** Dates that could not be listed or still miss records. */
  failedDates: number;
  retrying: number;
  lastTen: number;
  lastHour: number;
  /** A date the walk was at, an hour ago or longer. */
  walk: { date: string; at: number } | null;
};
export type Pacer = {
  next: number;
  day: number;
  count: number;
  gap?: number;
  challengedAt?: number;
};
export type JoinFacts = {
  id: string;
  status: string | null;
  phase: string | null;
  error: string | null;
  declared: number | null;
  stored: number | null;
};

export const kindOf = (county: CountyInfo, plan: Plan, id: string) => {
  const { mode } = plan.sources[id]!;
  return mode === "bulk"
    ? "bulk"
    : mode === "list" && !county.settings.sources?.[id]?.list
      ? "dates"
      : "list";
};
export const siteOf = (county: CountyInfo, id: string) =>
  county.settings.sources?.[id]?.site ??
  `${county.settings.site ?? county.name}~${id}`;

export function readSources(
  db: DatabaseSync,
  county: CountyInfo,
  plan: Plan,
  now: number,
) {
  const saved = db
    .prepare(
      // The list of failed dates can take megabytes; only its length matters.
      `SELECT source_id AS id, json_remove(progress, '$.retries') AS progress,
              coalesce(json_array_length(progress, '$.retries'), 0) AS failedDates
       FROM sources WHERE config_commit = ?`,
    )
    .all(plan.configCommit) as {
    id: string;
    progress: string;
    failedDates: number;
  }[];
  return new Map(
    Object.keys(plan.sources).map((id): [string, SourceFacts] => {
      const row = saved.find((s) => s.id === id);
      const progress: Progress = JSON.parse(row?.progress ?? "{}");
      const { list } = progress;
      const { retrying } = db
        .prepare(
          `SELECT count(*) AS retrying FROM requests WHERE source_id = ? AND config_commit = ?
             AND next_retry_at IS NOT NULL ${list ? "AND run_id = ?" : "AND run_id <> 'catch-up'"}`,
        )
        .get(id, plan.configCommit, ...(list ? [list] : [])) as {
        retrying: number;
      };
      const { lastHour, lastTen } = db
        .prepare(
          `SELECT count(*) AS lastHour, count(*) FILTER (WHERE registered_at > ?) AS lastTen
           FROM records WHERE source_id = ? AND config_commit = ? AND registered_at > ?`,
        )
        .get(now - 10 * MINUTE, id, plan.configCommit, now - HOUR) as {
        lastHour: number;
        lastTen: number;
      };
      const walk =
        kindOf(county, plan, id) === "dates"
          ? (db
              .prepare(
                // A run is named "2004-02-24-backfill-<pass>". Dates tried
                // again are newer than the walk, so the oldest one is right.
                `SELECT substr(min(run_id), 1, 10) AS date, max(registered_at) AS at FROM (
                   SELECT run_id, registered_at FROM records
                   WHERE source_id = ? AND config_commit = ? AND registered_at <= ?
                   ORDER BY registered_at DESC LIMIT 200)
                 WHERE run_id LIKE '%-backfill-%'`,
              )
              .get(id, plan.configCommit, now - HOUR) as {
              date: string | null;
              at: number;
            })
          : null;
      return [
        id,
        {
          progress,
          failedDates: row?.failedDates ?? 0,
          retrying,
          lastTen,
          lastHour,
          walk: walk?.date ? { date: walk.date, at: walk.at } : null,
        },
      ];
    }),
  );
}

export const readJoins = (db: DatabaseSync, commit: string) =>
  db
    .prepare(
      `SELECT dataset_id AS id, status, substr(last_error, 1, 300) AS error,
              job ->> 'phase' AS phase, job ->> 'declaredCount' AS declared,
              job ->> 'committedRecords' AS stored
       FROM datasets WHERE config_commit = ? AND assembler IS NOT NULL`,
    )
    .all(commit) as JoinFacts[];

/** Records of the sources that walk through dates, found since then. */
export const foundSince = (
  db: DatabaseSync,
  commit: string,
  ids: string[],
  since: number,
) =>
  ids.reduce(
    (sum, id) =>
      sum +
      (db
        .prepare(
          "SELECT count(*) AS n FROM records WHERE source_id = ? AND config_commit = ? AND registered_at > ?",
        )
        .get(id, commit, since)!.n as number),
    0,
  );
