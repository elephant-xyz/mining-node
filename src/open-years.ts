// Which recording years a county still works on. The documents of such a year
// must stay on this machine: each mortgage that comes later would download the
// whole year again.
import {
  and,
  eq,
  gte,
  inArray,
  isNull,
  notInArray,
  sql,
  type SQL,
} from "drizzle-orm";
import { isCurrentVersion, readAside, type CountyDb } from "./county-db.ts";
import type { CountyPlan } from "./county-plan.ts";
import {
  publications,
  records,
  redos,
  requests,
  sources,
  steps,
} from "./county-schema.ts";
import { assembleConsumerId, transformConsumerId } from "./input-state.ts";
import { outputsOf } from "./publication-list.ts";
import type { SourceProgress } from "./source-worker.ts";

/** Says why a year is open, or nothing if all of its work is done. */
export type OpenYear = (year: string) => string | undefined;

const always =
  (why: string): OpenYear =>
  () =>
    why;

/** A run that lists one day is named after it, see `runId` in source-worker. */
const yearOf = (run: string) => /^(\d{4})-\d\d-\d\d-/.exec(run)?.[1];

/** What a source has not searched yet, or has to search again. */
function openDays(sourceId: string, p: SourceProgress): OpenYear {
  if (p.relisting) return always(`${sourceId} is listed once more`);
  if (p.mode !== "list")
    return p.listDone || p.bulkDone
      ? () => undefined
      : always(`${sourceId} is not listed yet`);
  const again = new Set(
    // Also days before `through`: they are wanted once it is lowered.
    [...(p.retries ?? []), ...(p.parked ?? [])].map((r) => r.date.slice(0, 4)),
  );
  return (year) => {
    if (again.has(year)) return `days of ${sourceId} have to be listed again`;
    // The days between the two are listed, both of them are the next to do.
    if (p.cursor && year <= p.cursor.slice(0, 4))
      return `${sourceId} is listed back to ${p.cursor}`;
    const recent = p.recent?.from ?? p.lastRecent;
    if (recent && year >= recent.slice(0, 4))
      return `${sourceId} is listed up to ${recent}`;
    return undefined;
  };
}

/**
 * Looks at everything between the listing of a day and the CAR. Work whose year
 * is not known keeps all years open. With `withRejected` a rejected record counts
 * as done: only new scripts can change that, and they make its step ready again.
 */
export async function openYears(
  db: CountyDb,
  plan: CountyPlan,
  group: string,
  /**
   * How many outputs the publisher has taken, of which version, and the input
   * archives of those that its CAR does not have yet.
   */
  taken: {
    activePin?: string | null;
    pinCursor: number;
    waiting: string[];
    withRejected: boolean;
  },
): Promise<OpenYear> {
  const { configCommit } = plan;
  const transforms = plan.publications[group] ?? [];
  const datasets = [
    ...new Set(transforms.map((id) => plan.transforms[id]?.dataset)),
  ].filter((id) => id !== undefined);
  const sourceIds = [
    ...new Set(datasets.flatMap((id) => plan.datasets[id]?.sources ?? [])),
  ];
  if (!sourceIds.length) return always("its sources are not known");
  if (!isCurrentVersion(db, plan) || taken.activePin !== configCommit)
    return always("the configuration changes");

  const checks: OpenYear[] = [];
  const progress = new Map(
    db
      .select()
      .from(sources)
      .where(eq(sources.configCommit, configCommit))
      .all()
      .map((row) => [row.sourceId, row.progress]),
  );
  for (const id of sourceIds) {
    const p = progress.get(id);
    if (!p) return always(`${id} has not begun`);
    checks.push(openDays(id, p));
  }

  // By their ID, for which both tables have an index.
  const consumers = [
    ...transforms.map((id) =>
      transformConsumerId(plan.transforms[id].dataset, id),
    ),
    ...datasets.map(assembleConsumerId),
  ];
  const stepsWhere = (status: SQL) =>
    readAside<[string | null]>(
      db,
      db
        .selectDistinct({ run: records.runId })
        .from(steps)
        .leftJoin(records, eq(records.archiveId, steps.archiveId))
        .where(
          and(
            eq(steps.configCommit, configCommit),
            inArray(steps.consumerId, consumers),
            status,
          ),
        ),
    );
  const waiting: [string, Promise<[string | null][]>][] = [
    [
      "records have to be downloaded",
      readAside(
        db,
        db
          // One to fetch again is in a run that does not tell its day.
          .selectDistinct({
            run: sql`coalesce(${records.runId}, ${requests.runId})`,
          })
          .from(requests)
          .leftJoin(records, eq(records.archiveId, requests.archiveId))
          .where(
            and(
              eq(requests.configCommit, configCommit),
              inArray(requests.sourceId, sourceIds),
              // Like a rejected record, one that was given up rarely comes.
              taken.withRejected ? isNull(requests.gaveUpAt) : undefined,
            ),
          ),
      ),
    ],
    [
      "records have to be transformed",
      stepsWhere(
        notInArray(steps.status, ["completed", "skipped", "rejected"]),
      ),
    ],
    [
      "records have to be made again",
      readAside(
        db,
        db
          .selectDistinct({ run: records.runId })
          .from(redos)
          .leftJoin(records, eq(records.archiveId, redos.archiveId))
          .where(
            and(
              inArray(redos.consumerId, consumers),
              notInArray(redos.status, ["skipped", "rejected"]),
            ),
          ),
      ),
    ],
    [
      "outputs are not in the CAR yet",
      readAside(
        db,
        db
          .selectDistinct({ run: records.runId })
          .from(publications)
          .leftJoin(
            records,
            sql`${records.archiveId} = ${publications.lineage} ->> 'inputArchiveId'`,
          )
          .where(
            and(
              outputsOf(group, configCommit),
              gte(publications.position, taken.pinCursor),
            ),
          ),
      ),
    ],
    [
      "outputs are not in the CAR yet",
      readAside(
        db,
        db
          .selectDistinct({ run: records.runId })
          .from(sql`json_each(${JSON.stringify(taken.waiting)}) AS waiting`)
          .leftJoin(records, sql`${records.archiveId} = waiting.value`),
      ),
    ],
  ];
  if (!taken.withRejected)
    waiting.push([
      "records were rejected",
      stepsWhere(eq(steps.status, "rejected")),
    ]);
  const found = await Promise.all(waiting.map(([, rows]) => rows));
  for (const [i, [why]] of waiting.entries()) {
    const years = new Set(found[i].map(([run]) => run && yearOf(run)));
    checks.push((year) =>
      [...years].some((y) => !y || y === year) ? why : undefined,
    );
  }
  // The configuration may have changed since the first look.
  if (!isCurrentVersion(db, plan)) return always("the configuration changes");
  return (year) => {
    for (const check of checks) {
      const why = check(year);
      if (why) return why;
    }
    return undefined;
  };
}
