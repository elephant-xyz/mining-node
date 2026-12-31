// The slower facts about a running county: where each source stands, how fast
// it was, and the joins.
import type { DatabaseSync } from "node:sqlite";
import type { CountyInfo, Plan } from "../../fleet.ts";
import { HOUR, MINUTE } from "../../history.ts";
import { keepsGivenUp } from "../problems/facts.ts";
import { recordName } from "../problems/samples.ts";
import { cause, commonest } from "../problems/texts.ts";

/** Failures of one download: half an hour of trying. */
const PATIENCE = 5;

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
  /** Wanted dates that could not be listed or still miss records. */
  failedDates: number;
  retrying: number;
  /** Failed so long that the node gave them up. Not among `retrying`. */
  unavailable: number;
  /** A few of the others that failed again and again, and why. Not told for dates. */
  stubborn: { names: string[]; error: string | null };
  lastTen: number;
  lastHour: number;
  /** A date the walk was at a day ago, or when it began. */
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

/** Where the walk back through dates ends. */
export const throughOf = ({ settings }: CountyInfo, id: string) =>
  (settings.sources?.[id]?.backfill ?? settings.backfill)?.through ?? "";

export function readSources(
  db: DatabaseSync,
  county: CountyInfo,
  plan: Plan,
  now: number,
) {
  const saved = db.prepare(
    // The list of failed dates can take megabytes; only its length matters. The
    // node puts dates before the end of the walk last and leaves them alone, so
    // the whole list is looked through only when its last date is one of them.
    `SELECT json_remove(progress, '$.retries') AS progress,
            iif(progress ->> '$.retries[#-1].date' < :through,
              (SELECT count(*) FROM json_each(progress, '$.retries')
               WHERE value ->> 'date' >= :through OR value ->> 'run' NOT LIKE '%-backfill-%'),
              coalesce(json_array_length(progress, '$.retries'), 0)) AS failedDates
     FROM sources WHERE source_id = :id AND config_commit = :commit`,
  );
  const gaveUp = keepsGivenUp(db);
  return new Map(
    Object.keys(plan.sources).map((id): [string, SourceFacts] => {
      const through = throughOf(county, id);
      const row = saved.get({ through, id, commit: plan.configCommit }) as
        | { progress: string; failedDates: number }
        | undefined;
      const progress: Progress = JSON.parse(row?.progress ?? "{}");
      const { list } = progress;
      const failed = `FROM requests WHERE source_id = ? AND config_commit = ?
             AND next_retry_at IS NOT NULL ${list ? "AND run_id = ?" : "AND run_id <> 'catch-up' AND (run_id >= ? OR run_id NOT LIKE '%-backfill-%')"}`;
      const which = [id, plan.configCommit, list ?? through];
      const count = (more = "") =>
        db.prepare(`SELECT count(*) AS n ${failed} ${more}`).get(...which)!
          .n as number;
      const unavailable = gaveUp ? count("AND gave_up_at IS NOT NULL") : 0;
      const retrying = count() - unavailable;
      const stubborn =
        kindOf(county, plan, id) === "dates"
          ? []
          : (
              db
                .prepare(
                  // Those that failed most often wait longest.
                  `SELECT record_key AS key, row, attempts, last_error AS error ${failed}
                   ${gaveUp ? "AND gave_up_at IS NULL" : ""}
                   ORDER BY next_retry_at DESC LIMIT 50`,
                )
                .all(...which) as {
                key: string;
                row: string;
                attempts: number;
                error: string | null;
              }[]
            ).filter(({ attempts }) => attempts >= PATIENCE);
      const { lastHour, lastTen } = db
        .prepare(
          `SELECT count(*) AS lastHour, count(*) FILTER (WHERE registered_at > ?) AS lastTen
           FROM records WHERE source_id = ? AND config_commit = ? AND registered_at > ?`,
        )
        .get(now - 10 * MINUTE, id, plan.configCommit, now - HOUR) as {
        lastHour: number;
        lastTen: number;
      };
      const began =
        kindOf(county, plan, id) === "dates" &&
        (db
          .prepare(
            "SELECT min(registered_at) AS at FROM records WHERE source_id = ? AND config_commit = ?",
          )
          .get(id, plan.configCommit)!.at as number | null);
      const walk =
        typeof began === "number"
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
              .get(
                id,
                plan.configCommit,
                Math.max(now - 24 * HOUR, began + 10 * MINUTE),
              ) as {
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
          unavailable,
          stubborn: {
            names: stubborn.slice(0, 3).map((r) => recordName(r.key, r.row)),
            error: commonest(stubborn.map((r) => cause(r.error))),
          },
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
