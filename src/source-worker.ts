import { join } from "node:path";
import { setImmediate as breathe } from "node:timers/promises";
import * as r from "@restatedev/restate-sdk";
import {
  and,
  count,
  eq,
  gte,
  inArray,
  isNotNull,
  isNull,
  like,
  lte,
  min,
  notLike,
  or,
  sql,
  type SQL,
} from "drizzle-orm";
import { CATCH_UP_RUN, oldZipDeleted } from "./catch-up.ts";
import {
  listComplete,
  listId,
  listReport,
  readList,
  readRows,
  stopReason,
  uniqueRows,
  type SiteStop,
} from "./cli-prepare.ts";
import { isCanonicalProxyUrl, resolveSourceConfig } from "./config.ts";
import {
  countyMigrated,
  isCurrentVersion,
  type CountyDb,
  readAside,
  syncCountyDb,
} from "./county-db.ts";
import {
  FULL_COMMIT_SHA,
  type CountyPlan,
  type SourceMode,
} from "./county-plan.ts";
import {
  datasets,
  records,
  requests,
  sources,
  steps,
} from "./county-schema.ts";
import type { AssemblyRunInput } from "./dataset-dispatch.ts";
import {
  createRecordFetcher,
  withSourceCli,
  type fetchRecord,
  type FetchDeps,
  type FetchResult,
  type SharedCounty,
  type SourceInput,
} from "./fetch-record.ts";
import {
  assembleConsumerId,
  datasetsForSource,
  sourceArchiveKey,
  sourceRecordKey,
  type DatasetMeta,
} from "./input-state.ts";
import { localCliFailure, short } from "./mortgage-publish.ts";
import {
  day,
  HELD_BACKFILL,
  holdBackfill,
  retryUnlisted,
  schedule,
  type Window,
} from "./schedule.ts";

export type { SharedCounty } from "./fetch-record.ts";
type Retry = {
  date: string;
  run: string;
  due: number;
  attempt: number;
  /** When its last turn ended. */
  triedAt?: number;
  /** Its last turn closed the gate of the site. */
  held?: boolean;
  /** Its list was complete, only rows of it failed. */
  listed?: boolean;
};

export type SourceWorkerStatus = {
  sourceId?: string;
  mode?: SourceMode;
  configCommit?: string;
  pass?: string;
  cursor?: string;
  recent?: Window & { through: string };
  lastRecent?: string;
  /** Runs with failed rows, or whose listing failed, and when each is due. */
  retries?: Retry[];
  /** Backfill days that wait until `through` is lowered again. */
  parked?: Retry[];
  listDone?: boolean;
  bulkDone?: boolean;
  blockedUntil?: number;
  proxyFailures?: number;
  error?: string;
  running?: boolean;
  expected?: number;
  prepared?: number;
};

export type SourceCompletion = {
  name: string;
  sourceId: string;
  again?: boolean;
};

export type SourceProgress = SourceWorkerStatus & {
  retried?: boolean;
  /**
   * The backfill waits until a day can be listed. Set at the end of a turn, so
   * a release that replays one never differs.
   */
  holding?: boolean;
  /** The site it was listed on. */
  host?: string;
  /** The run of the CSV list whose rows are all in `requests` or fetched. */
  list?: string;
  proxyRoute?: string;
  /**
   * Its site or mode changed, so everything is listed once more. Until then
   * rows that have a record are skipped.
   */
  relisting?: boolean;
};

/**
 * Puts the newest day first, and days before `through` aside. While a day
 * closes the gate of the site, all take turns: the one tried longest ago first.
 */
function sortRetries(p: SourceProgress, through = ""): SourceProgress {
  const old = (r: Retry) => r.date < through && r.run.includes("-backfill-");
  // An older release that replays a turn saves the two apart.
  const all = [...(p.retries ?? []), ...(p.parked ?? [])];
  const turns = all.some((r) => r.held && !old(r));
  all.sort(
    (a, b) =>
      (turns ? (a.triedAt ?? 0) - (b.triedAt ?? 0) : 0) ||
      b.date.localeCompare(a.date),
  );
  const parked = all.filter(old);
  const retries = all.filter((r) => !old(r));
  // What went wrong with a day that is not wanted now does not matter.
  const settled = parked.length && !retries.length && !p.blockedUntil;
  return { ...p, retries, parked, error: settled ? undefined : p.error };
}

type Run = { sourceId: string; configCommit: string; runId: string };
type Outcome = {
  more: boolean; // rows are left
  retryOnly: boolean; // every one of them has failed before
  due?: number; // when the first of those may be tried again
  listed?: boolean; // the day has its rows
  stopped?: SiteStop;
};

const askedSite = (one: FetchResult) =>
  one.outcome !== "stopped" || !one.stopped.unasked;
type Listing = { listed: boolean; stopped?: SiteStop };

const LIST_CHUNK = 1000;
// A turn hands back after this many rows or this long, whichever is first.
const TURN_ROWS = 300;
const TURN_MS = 60_000;
const PAUSE_CHECK_MS = 5_000;
// How long a source goes from turn to turn before the fleet looks at it again.
const ON_ITS_OWN_MS = 3_600_000;

const inRun = ({ sourceId, configCommit, runId }: Run) =>
  and(
    eq(requests.sourceId, sourceId),
    eq(requests.configCommit, configCommit),
    eq(requests.runId, runId),
  );

const awaited = isNull(requests.gaveUpAt);

const hasRequests = (db: CountyDb, run: Run, which?: SQL) =>
  !!db
    .select({ index: requests.recordIndex })
    .from(requests)
    .where(and(inRun(run), which))
    .limit(1)
    .get();

const asRequest = (run: Run, row: string, recordIndex: number) => ({
  ...run,
  recordIndex,
  recordKey: sourceRecordKey({ sourceId: run.sourceId, row }),
  row,
});

/**
 * Adds a listed window at once. Listed again, it skips what was fetched: by
 * this run, or with `everFetched` by any.
 */
function addWindow(
  db: CountyDb,
  run: Run,
  rows: string[],
  everFetched = false,
) {
  db.transaction(
    (tx) => {
      // Listed again, they start afresh.
      tx.delete(requests)
        .where(and(inRun(run), isNotNull(requests.gaveUpAt)))
        .run();
      const got = tx
        .select({ key: records.recordKey, index: records.recordIndex })
        .from(records)
        .where(
          and(
            eq(records.sourceId, run.sourceId),
            eq(records.configCommit, run.configCommit),
            eq(records.runId, run.runId),
          ),
        )
        .orderBy(records.recordIndex)
        .all();
      const fetched = new Set(got.map(({ key }) => key));
      const last = got.at(-1)?.index ?? 0;
      const fresh = rows
        .map((row, i) => asRequest(run, row, last + i + 1))
        .filter(
          ({ recordKey }) =>
            !fetched.has(recordKey) &&
            !(
              everFetched &&
              tx
                .select({ id: records.archiveId })
                .from(records)
                .where(
                  and(
                    eq(records.sourceId, run.sourceId),
                    eq(records.configCommit, run.configCommit),
                    eq(records.recordKey, recordKey),
                  ),
                )
                .limit(1)
                .get()
            ),
        );
      for (let i = 0; i < fresh.length; i += LIST_CHUNK)
        tx.insert(requests)
          .values(fresh.slice(i, i + LIST_CHUNK))
          .run();
    },
    { behavior: "immediate" },
  );
}

/**
 * Adds a CSV list in short transactions: it can hold hundreds of thousands of
 * rows. Its progress names the run only once all are in, and a row keeps its
 * number, so an interrupted list is simply added again.
 */
async function addList(db: CountyDb, run: Run, rows: string[]) {
  for (let start = 0; start < rows.length; start += LIST_CHUNK) {
    const chunk = rows
      .slice(start, start + LIST_CHUNK)
      .map((row, i) => asRequest(run, row, start + i + 1));
    const fetched = new Set(
      db
        .select({ key: records.recordKey })
        .from(records)
        .where(
          and(
            eq(records.sourceId, run.sourceId),
            eq(records.configCommit, run.configCommit),
            inArray(
              records.recordKey,
              chunk.map(({ recordKey }) => recordKey),
            ),
          ),
        )
        .all()
        .map(({ key }) => key),
    );
    const fresh = chunk.filter(({ recordKey }) => !fetched.has(recordKey));
    if (fresh.length)
      db.insert(requests).values(fresh).onConflictDoNothing().run();
    await breathe();
  }
}

/** Forgets what earlier versions of the list still wanted. */
async function dropOldLists(db: CountyDb, run: Run) {
  while (
    db.run(sql`DELETE FROM ${requests} WHERE rowid IN (
      SELECT rowid FROM ${requests}
      WHERE ${requests.sourceId} = ${run.sourceId}
        AND ${requests.configCommit} = ${run.configCommit}
        AND ${requests.runId} LIKE 'list-%'
        AND ${requests.runId} <> ${run.runId}
      LIMIT ${LIST_CHUNK})`).changes
  )
    await breathe();
}

/**
 * The run of a bulk source's only file: the one that an earlier version
 * started or finished, else a new one.
 */
function bulkRun(db: CountyDb, sourceId: string, configCommit: string): string {
  for (const table of [requests, records]) {
    const known = db
      .select({ runId: table.runId })
      .from(table)
      .where(
        and(
          eq(table.sourceId, sourceId),
          eq(table.configCommit, configCommit),
          like(table.runId, "bulk-%"),
        ),
      )
      .limit(1)
      .get();
    if (known) return known.runId;
  }
  return "bulk-" + configCommit;
}

/** Records one finished source of a joined dataset; true once it can be joined. */
function completeSource(
  db: CountyDb,
  { datasetId, configCommit, sources, transforms, assemble }: DatasetMeta,
  sourceId: string,
  now: number,
) {
  return db.transaction(
    (tx) => {
      // A dataset added later may still wait for ZIPs that were deleted.
      const awaitsZip = tx
        .select({ one: sql`1` })
        .from(requests)
        .innerJoin(steps, eq(steps.archiveId, requests.archiveId))
        .where(
          and(
            inRun({ sourceId, configCommit, runId: CATCH_UP_RUN }),
            eq(steps.consumerId, assembleConsumerId(datasetId)),
            eq(steps.status, "pending"),
          ),
        )
        .limit(1)
        .get();
      if (awaitsZip) return false;
      const same = and(
        eq(datasets.datasetId, datasetId),
        eq(datasets.configCommit, configCommit),
      );
      const known = tx.select().from(datasets).where(same).get();
      const completedSources = {
        [sourceId]: now,
        ...known?.completedSources,
      };
      const ready = sources.every((id) => Object.hasOwn(completedSources, id));
      const waiting = !known?.status || known.status === "waiting";
      const next = {
        completedSources,
        // The county can ask for more data groups under the same config.
        transforms,
        ...(waiting
          ? { status: ready ? ("ready" as const) : ("waiting" as const) }
          : {}),
        updatedAt: now,
      };
      tx.insert(datasets)
        .values({
          datasetId,
          configCommit,
          sources,
          assembler: assemble,
          attempts: 0,
          ...next,
        })
        .onConflictDoUpdate({
          target: [datasets.datasetId, datasets.configCommit],
          set: next,
        })
        .run();
      return ready && known?.status !== "completed";
    },
    { behavior: "immediate" },
  );
}

// Restate needs its own combinator for durable calls; test fakes return plain
// promises.
const firstOf = <T>(calls: Promise<T>[]): Promise<T> =>
  calls.every(r.isRestatePromise)
    ? r.RestatePromise.race(calls as r.RestatePromise<T>[])
    : Promise.race(calls);

export function sourceWorker(
  deps: FetchDeps & {
    /** Whether the node wants no new work: low disk space or an update. */
    paused: (ctx: r.ObjectContext) => Promise<boolean>;
    dispatchRecords: (
      ctx: r.ObjectContext,
      msg: { c: SharedCounty; plan: CountyPlan },
      now?: number,
    ) => void;
    dispatchAssembly: (ctx: r.ObjectContext, msg: AssemblyRunInput) => void;
    /** Whether the last fleet pass would start no source, for the same reasons. */
    onHold: () => boolean;
    nextTurn: (ctx: r.ObjectContext, input: SourceInput) => void;
    done: (ctx: r.ObjectContext, result: SourceCompletion) => void;
  },
) {
  const fetcher = createRecordFetcher(deps);

  async function runTurn(
    ctx: r.ObjectContext,
    input: SourceInput,
    batched: boolean,
  ): Promise<void> {
    const { c, plan, sourceId, sourceProxy } = input;
    const { configCommit } = plan;
    const result: SourceCompletion = {
      name: c.county,
      sourceId,
      again: false,
    };
    const planned = Object.hasOwn(plan.sources, sourceId)
      ? plan.sources[sourceId]
      : undefined;
    const s: SourceProgress = {
      sourceId,
      mode: planned?.mode,
      host: planned?.host,
      configCommit,
    };
    let loaded = false;
    let isRetry: boolean | undefined;
    const saveProgress = async () => {
      if (loaded)
        await ctx.run("save-progress", async () => {
          const { parked = [], ...rest } = s;
          const progress = {
            ...rest,
            retries: [...(s.retries ?? []), ...parked],
            // Also after a stop or an error: a day that always ends so must
            // not keep new days waiting.
            retried: isRetry ?? s.retried,
          };
          deps
            .db(plan.fips)
            .insert(sources)
            .values({ sourceId, configCommit, progress })
            .onConflictDoUpdate({
              target: [sources.sourceId, sources.configCommit],
              set: { progress },
            })
            .run();
        });
      ctx.set("status", s);
    };
    let retryMs = c.retryMs;
    let retryable = false;
    let next: SourceInput | undefined;
    try {
      if (!c.enabled || !planned) return;
      // The previous release's calls can arrive before its progress has.
      if (
        !(await ctx.run(
          "migrated",
          async () =>
            countyMigrated(deps.root, plan.fips) &&
            // Nor may a call do anything that carries an old plan.
            isCurrentVersion(deps.db(plan.fips), plan),
        ))
      )
        return;
      if (!FULL_COMMIT_SHA.test(configCommit))
        throw new r.TerminalError(
          "Invalid pinned config commit: " + configCommit,
        );
      const prior = await ctx.run("load-progress", async () => {
        const saved = deps
          .db(plan.fips)
          .select({ progress: sources.progress })
          .from(sources)
          .where(
            and(
              eq(sources.sourceId, sourceId),
              eq(sources.configCommit, configCommit),
            ),
          )
          .get()?.progress;
        if (!saved) return null;
        // Decided here, so another release that replays the turn takes the
        // same day.
        const { backfill } = resolveSourceConfig(c, sourceId);
        return sortRetries(saved, backfill?.through);
      });
      Object.assign(s, { ...prior, ...s });
      loaded = true;
      const resolved = resolveSourceConfig(c, sourceId);
      retryMs = resolved.retryMs;
      if (resolved.proxy !== undefined) {
        if (!isCanonicalProxyUrl(sourceProxy))
          throw new r.TerminalError(
            "Missing or invalid source proxy configuration",
          );
      } else if (sourceProxy !== undefined) {
        throw new r.TerminalError(
          "Unexpected source proxy for unproxied source",
        );
      }
      if (s.proxyFailures && s.proxyRoute !== sourceProxy) {
        delete s.blockedUntil;
        delete s.proxyFailures;
        delete s.proxyRoute;
        delete s.error;
      }
      const now = await ctx.date.now();
      const { assignedAt = now } = input;
      if (now - assignedAt < ON_ITS_OWN_MS) next = { ...input, assignedAt };
      if ((s.blockedUntil ?? 0) > now) return void ctx.set("status", s);
      delete s.blockedUntil;

      const step = async <T>(name: string, fn: () => T | Promise<T>) => {
        ctx.set("status", { ...s, running: true });
        const output = await ctx.run(name, async () => {
          try {
            await deps.verify(c, sourceId, sourceProxy);
            return await fn();
          } catch (e) {
            console.warn(
              `${c.county}.${sourceId}`,
              name,
              String(e).slice(0, 300),
            );
            throw new r.TerminalError(
              `${sourceId} ${name} failed: ${String(e).slice(0, 200)}`,
            );
          }
        });
        delete s.error;
        return output;
      };

      // Restate remembers that a list was added, or that nothing is left of it.
      // A power cut must not undo either in the database: its rows would never
      // be fetched. So these steps sync before they end.

      /** Lists a date unless its rows are already waiting. */
      const listDate = (runId: string, date: string) =>
        step("list", async (): Promise<Listing> => {
          const run = { sourceId, configCommit, runId };
          const db = deps.db(plan.fips);
          if (hasRequests(db, run, awaited)) {
            await syncCountyDb(db);
            return { listed: true };
          }
          const scratch = sourceArchiveKey({
            fips: plan.fips,
            ...run,
            recordIndex: 1,
          });
          return withSourceCli(deps, input, scratch, async (prepare, dir) => {
            const path = join(dir, "rows.jsonl");
            const label = `${c.county}.${sourceId}: list ${date}`;
            const { ok, report } = await prepare(
              "list",
              "--from",
              date,
              "--to",
              date,
              "--output-jsonl",
              path,
            );
            if (!ok) {
              localCliFailure(label, report);
              const stopped = await stopReason(report, sourceProxy);
              return { listed: false, stopped };
            }
            const rows = await readRows(path);
            if (!listComplete(listReport(report), rows.length)) {
              console.warn(
                `${label} is incomplete (${rows.length} rows): ${short(report)}`,
              );
              return { listed: false };
            }
            // Recent rows are mined again on purpose, except the
            // first time.
            const minedAgain = s.lastRecent && runId.includes("-recent-");
            addWindow(db, run, rows, s.relisting && !minedAgain);
            await syncCountyDb(db);
            return { listed: true };
          });
        });

      // One browser at a time for each source that needs one.
      const width =
        resolved.profileDir || planned.browser
          ? 1
          : resolved.pacing.concurrency;

      /**
       * Fetches a turn's worth of a run's rows, several at a time. With `again`
       * those that it had given up.
       */
      const fetchRows = async (
        runId: string,
        again = false,
      ): Promise<Outcome> => {
        const run = { sourceId, configCommit, runId };
        const catchingUp = runId === CATCH_UP_RUN;
        const picked = await step("pick", () => {
          const next = deps
            .db(plan.fips)
            .select({
              index: requests.recordIndex,
              due: requests.nextRetryAt,
            })
            .from(requests)
            .where(
              and(
                inRun(run),
                again ? isNotNull(requests.gaveUpAt) : awaited,
                catchingUp ? oldZipDeleted(deps.db(plan.fips)) : undefined,
              ),
            )
            .orderBy(requests.nextRetryAt, requests.recordIndex)
            .limit(resolved.batchSize ?? TURN_ROWS)
            .all();
          // New rows go alone. A site can hold the source at each failed row,
          // and the run is only left for the next one once all were tried.
          const fresh = catchingUp
            ? []
            : next.filter(({ due }) => due === null);
          const rows = fresh.length
            ? fresh
            : next.filter(({ due }) => (due ?? 0) <= now);
          return {
            // Keeps each start apart from an earlier one of the same row.
            turn: crypto.randomUUID(),
            rows: rows.map(({ index }) => index),
          };
        });
        const waiting = picked.rows;
        let fetched = 0;
        let stopped: SiteStop | undefined;
        let asked = false;
        let halted: string | undefined;
        if (batched) {
          if (waiting.length && !(await deps.paused(ctx))) {
            const signal = ctx.request().attemptCompletedSignal;
            ({ fetched, stopped, asked, halted } = await ctx.run(
              "fetch-batch",
              async () => {
                const began = Date.now();
                const stamp = () => now + (Date.now() - began);
                const queue = [...waiting];
                const active = new Map<number, Promise<void>>();
                // Storing a ZIP takes as long as fetching it, so the next
                // fetch does not wait for that. At most twice as many
                // records are in work as the site allows fetches.
                const atSite = new Set<number>();
                let done = 0;
                let batchStopped: SiteStop | undefined;
                let batchAsked = false;
                let batchHalted: string | undefined;
                const fill = () => {
                  if (
                    batchStopped ||
                    batchHalted ||
                    signal?.aborted ||
                    deps.onHold() ||
                    stamp() - now >= TURN_MS
                  ) {
                    queue.length = 0;
                    return;
                  }
                  while (
                    atSite.size < width &&
                    active.size < width * 2 &&
                    queue.length
                  ) {
                    const recordIndex = queue.shift()!;
                    atSite.add(recordIndex);
                    const downloaded = () => {
                      atSite.delete(recordIndex);
                      fill();
                    };
                    active.set(
                      recordIndex,
                      fetcher
                        .fetchOne(
                          { ...input, runId, recordIndex },
                          { now: stamp, signal, downloaded },
                        )
                        .then(settle),
                    );
                  }
                };
                const settle = (one: FetchResult) => {
                  active.delete(one.recordIndex);
                  atSite.delete(one.recordIndex);
                  batchAsked ||= askedSite(one);
                  if (one.outcome === "fetched") done++;
                  else if (one.outcome === "halted") batchHalted = one.error;
                  else if (
                    one.outcome === "stopped" &&
                    (one.stopped.retryAfterSeconds ?? 0) >=
                      (batchStopped?.retryAfterSeconds ?? 0)
                  )
                    batchStopped = one.stopped;
                  fill();
                };
                fill();
                while (active.size) await Promise.race(active.values());
                return {
                  fetched: done,
                  stopped: batchStopped,
                  asked: batchAsked,
                  halted: batchHalted,
                };
              },
            ));
            if (fetched) {
              if (!catchingUp) s.prepared = (s.prepared ?? 0) + fetched;
              ctx.set("status", { ...s, running: true });
            }
          }
        } else {
          // ponytail: legacy per-record FetchRecord branch; remove once advance is drained during planned maintenance.
          const active = new Map<number, Promise<FetchResult>>();
          let checked = now;
          for (;;) {
            while (active.size < width && waiting.length) {
              const recordIndex = waiting.shift()!;
              const key = `${sourceArchiveKey({ fips: plan.fips, ...run, recordIndex })}~${picked.turn}`;
              active.set(
                recordIndex,
                ctx
                  .workflowClient<ReturnType<typeof fetchRecord>>(
                    { name: "FetchRecord" },
                    key,
                  )
                  .run({ ...input, runId, recordIndex }),
              );
            }
            if (!active.size) break;
            const one = await firstOf([...active.values()]);
            active.delete(one.recordIndex);
            asked ||= askedSite(one);
            if (one.outcome === "fetched") {
              fetched++;
              if (!catchingUp) s.prepared = (s.prepared ?? 0) + 1;
              ctx.set("status", { ...s, running: true });
            } else if (one.outcome === "halted") halted = one.error;
            else if (
              one.outcome === "stopped" &&
              (one.stopped.retryAfterSeconds ?? 0) >=
                (stopped?.retryAfterSeconds ?? 0)
            )
              stopped = one.stopped;
            if (waiting.length && one.at - checked >= PAUSE_CHECK_MS) {
              checked = one.at;
              if (await deps.paused(ctx)) waiting.length = 0;
            }
            if (stopped || halted || one.at - now >= TURN_MS)
              waiting.length = 0;
          }
        }
        if (fetched) {
          delete s.proxyFailures;
          delete s.proxyRoute;
          deps.dispatchRecords(ctx, { c, plan }, now);
        }
        if (halted)
          throw new r.TerminalError(`${sourceId} fetch failed: ${halted}`);
        // An older release journaled the batch without `asked`.
        if (asked !== false) delete stopped?.unasked;
        if (catchingUp || again)
          return { more: false, retryOnly: false, stopped };
        // A list can have more than a million rows left.
        const left = await step("left", async () => {
          const db = deps.db(plan.fips);
          const [[all, failed, due]] = await readAside<
            [number, number, number | null]
          >(
            db,
            db
              .select({
                all: count(),
                failed: count(requests.nextRetryAt),
                due: min(requests.nextRetryAt),
              })
              .from(requests)
              .where(inRun(run)),
          );
          // Apart, so that a long list is still counted in its index alone.
          const givenUp = db
            .$count(requests, and(inRun(run), isNotNull(requests.gaveUpAt)))
            .sync();
          const rows = all - givenUp;
          if (!rows) await syncCountyDb(db);
          const tried = failed - givenUp;
          if (!givenUp || !tried) return { rows, tried, due, givenUp };
          const next = db
            .select({ due: min(requests.nextRetryAt) })
            .from(requests)
            .where(and(inRun(run), awaited))
            .get();
          return { rows, tried, due: next?.due ?? null, givenUp };
        });
        if (resolved.list || planned.mode === "bulk")
          s.prepared = (s.expected ?? 0) - left.rows - (left.givenUp ?? 0);
        return {
          more: left.rows > 0,
          retryOnly: left.rows > 0 && left.tried === left.rows,
          due: left.due ?? undefined,
          stopped,
        };
      };

      const runComplete = async () => {
        for (const meta of datasetsForSource(plan, sourceId)) {
          if (!meta.assemble) continue;
          const at = await ctx.date.now();
          const { datasetId } = meta;
          if (
            await step("source-complete", () =>
              completeSource(deps.db(plan.fips), meta, sourceId, at),
            )
          )
            deps.dispatchAssembly(ctx, { c, plan, datasetId });
        }
      };

      const applyOutcome = async (
        retries: Retry[],
        retry: Retry | undefined,
        date: string,
        runId: string,
        run: Outcome,
      ) => {
        const end = await ctx.date.now();
        if (run.stopped?.reason === "proxy_error") {
          const attempt = s.proxyFailures ?? 0;
          s.proxyFailures = attempt + 1;
          s.proxyRoute = sourceProxy;
          s.blockedUntil = end + Math.min(86400000, retryMs * 2 ** attempt);
          s.error = run.stopped.error ?? "Source proxy failed";
          return { end, stopped: true };
        }
        delete s.proxyFailures;
        delete s.proxyRoute;
        if (run.stopped) {
          if (run.stopped.unasked) {
            isRetry = undefined;
            // The turn before can have closed the gate with its last request.
            const tried = (r?: Retry) => r?.triedAt ?? 0;
            const last = retries.reduce<Retry | undefined>(
              (a, b) => (tried(b) > tried(a) ? b : a),
              undefined,
            );
            if (last) last.held = true;
          } else if (retry) {
            retry.triedAt = end;
            retry.held = true;
          }
          s.blockedUntil =
            end +
            Math.max(retryMs, (run.stopped.retryAfterSeconds ?? 0) * 1000);
          return { end, stopped: true };
        }
        if (retry) retries.splice(retries.indexOf(retry), 1);
        const attempt = retry?.attempt ?? 0;
        if (run.retryOnly || (retry && run.more)) {
          retries.push({
            date,
            run: runId,
            attempt: run.retryOnly ? attempt + 1 : 0,
            triedAt: end,
            // Rows carry their own back-off; a failed listing has none.
            due: run.retryOnly
              ? (run.due ?? end + Math.min(86400000, retryMs * 2 ** attempt))
              : end,
            ...(run.listed && { listed: true }),
          });
        }
        return { end, stopped: false };
      };

      /**
       * What a new reader needs: ZIPs that were already deleted. After those, a
       * run with rows that were given up long enough ago. One step for both, so
       * that a turn of the previous release is replayed as it was.
       */
      const catchUpDue = () =>
        ctx.run("catch-up-due", async (): Promise<boolean | string> => {
          const db = deps.db(plan.fips);
          const run = { sourceId, configCommit, runId: CATCH_UP_RUN };
          const zip = db
            .select({ index: requests.recordIndex })
            .from(requests)
            .where(
              and(
                inRun(run),
                or(
                  isNull(requests.nextRetryAt),
                  lte(requests.nextRetryAt, now),
                ),
                oldZipDeleted(db),
              ),
            )
            .limit(1)
            .get();
          if (zip) return true;
          const again = db
            .select({ runId: requests.runId })
            .from(requests)
            .where(
              and(
                eq(requests.sourceId, sourceId),
                eq(requests.configCommit, configCommit),
                isNotNull(requests.gaveUpAt),
                lte(requests.nextRetryAt, now),
                // Days that the walk no longer goes back to are left alone.
                resolved.backfill &&
                  or(
                    gte(requests.runId, resolved.backfill.through),
                    notLike(requests.runId, "%-backfill-%"),
                  ),
              ),
            )
            .orderBy(requests.nextRetryAt)
            .limit(1)
            .get();
          return again?.runId ?? false;
        });

      /** A dataset that joins this source may be newer than its last run. */
      const newJoin = () =>
        ctx.run("new-join", async () =>
          datasetsForSource(plan, sourceId).some(
            ({ datasetId, assemble }) =>
              assemble &&
              !deps
                .db(plan.fips)
                .select({ done: datasets.completedSources })
                .from(datasets)
                .where(
                  and(
                    eq(datasets.datasetId, datasetId),
                    eq(datasets.configCommit, configCommit),
                  ),
                )
                .get()?.done[sourceId],
          ),
        );

      /** Saves, and with nothing else due uses the turn to catch up. */
      const endTurn = async (allFetched = false) => {
        await saveProgress();
        if (result.again || s.blockedUntil) return;
        const due = await catchUpDue();
        if (due) {
          const { error } = s;
          const runId = due === true ? CATCH_UP_RUN : due;
          const run = await fetchRows(runId, due !== true);
          const { stopped } = await applyOutcome(
            [],
            undefined,
            runId,
            runId,
            run,
          );
          s.error ??= error;
          await saveProgress();
          if (stopped) return;
          result.again = !!(await catchUpDue());
        }
        if (allFetched && !result.again && (await newJoin()))
          await runComplete();
      };

      const runStatic = async (runId: string, onDone: () => void) => {
        const retries = (s.retries ?? []).filter((r) => r.run === runId);
        const retry = retries.find((r) => r.due <= now);
        if (retries.length && !retry) {
          s.error = "Waiting to retry failed preparation";
          return endTurn();
        }
        const run = await fetchRows(runId);
        const { end, stopped } = await applyOutcome(
          retries,
          retry,
          runId,
          runId,
          run,
        );
        if (!stopped) {
          if (!run.more) await runComplete();
          s.retries = retries;
          if (!run.more) onDone();
          else if (!run.retryOnly || (run.due ?? 0) <= end) result.again = true;
          else s.error = "Waiting to retry failed preparation";
        }
        await endTurn();
      };

      if (resolved.list) {
        const path = resolved.list;
        const state = await step("read-list", async () => {
          const id = await listId(path);
          const current =
            !!s.list?.startsWith(id) &&
            (s.listDone ||
              hasRequests(deps.db(plan.fips), {
                sourceId,
                configCommit,
                runId: s.list,
              }));
          return { id, current };
        });
        if (state.current && s.listDone) return await endTurn(true);
        if (!state.current) {
          // A new name for every later list keeps its row numbers, and
          // so its ZIPs, apart from an earlier list's.
          const runId = s.list ? `${state.id}-${now}` : state.id;
          const run = { sourceId, configCommit, runId };
          const expected = await step("add-list", async () => {
            const list = await readList(path);
            if (list.id !== state.id) throw Error("List changed");
            const rows = [...uniqueRows(list.rows)];
            const db = deps.db(plan.fips);
            await addList(db, run, rows);
            await dropOldLists(db, run);
            await syncCountyDb(db);
            return rows.length;
          });
          Object.assign(s, { list: runId, expected, listDone: false });
          delete s.relisting;
          await saveProgress();
        }
        return await runStatic(s.list!, () => {
          s.listDone = true;
        });
      }

      if (planned.mode === "bulk") {
        if (s.bulkDone) return await endTurn(true);
        const runId = await step("list", async () => {
          const db = deps.db(plan.fips);
          const runId = bulkRun(db, sourceId, configCommit);
          const run = { sourceId, configCommit, runId };
          const row = { request_identifier: sourceId, run: runId };
          if (!hasRequests(db, run)) addWindow(db, run, [JSON.stringify(row)]);
          await syncCountyDb(db);
          return runId;
        });
        s.expected = 1;
        return await runStatic(runId, () => {
          s.bulkDone = true;
        });
      }

      // list mode (date windows: recent + backfill + retries)
      if (resolved.backfill && s.pass !== resolved.backfill.pass) {
        s.cursor = resolved.backfill.startFrom;
        s.pass = resolved.backfill.pass;
        delete s.holding;
      }
      if (resolved.recent && !s.recent) {
        const window = schedule(resolved.recent, now, s.lastRecent);
        if (window)
          s.recent = {
            from: s.lastRecent ?? day(window.from, -1),
            to: day(window.to, -1),
            through: window.to,
          };
      }
      const recent = resolved.recent && s.recent;
      const history = () =>
        resolved.backfill &&
        !s.holding &&
        s.cursor &&
        s.cursor >= resolved.backfill.through
          ? s.cursor
          : undefined;
      const retries = (s.retries ??= []).filter(
        (r) => !r.run.startsWith("list-") && !r.run.startsWith("bulk-"),
      );
      s.retries = retries;
      const fresh = recent?.to ?? history();
      const retry =
        !fresh || !s.retried ? retries.find((r) => r.due <= now) : undefined;
      const date = retry?.date ?? fresh;
      if (!date) return await endTurn(!retries.length);
      isRetry = !!retry;
      const runId =
        retry?.run ??
        date + (recent ? "-recent-" + recent.through : "-backfill-" + s.pass);
      const listing = await listDate(runId, date);
      const run = listing.listed
        ? { ...(await fetchRows(runId)), listed: true }
        : { more: true, retryOnly: true, stopped: listing.stopped };
      const { end, stopped } = await applyOutcome(
        retries,
        retry,
        date,
        runId,
        run,
      );
      if (!stopped) {
        const advanceDate = !retry && (!run.more || run.retryOnly);
        const nextCursor = advanceDate && !recent ? day(date, -1) : s.cursor;
        const nextRecent =
          advanceDate && recent
            ? date > recent.from
              ? { ...recent, to: day(date, -1) }
              : undefined
            : s.recent;
        const nextHistory =
          resolved.backfill &&
          nextCursor &&
          nextCursor >= resolved.backfill.through;
        const open = !!(resolved.recent && nextRecent) || !!nextHistory;
        if (!run.more && !open && !retries.length) {
          await runComplete();
          if (!s.parked?.length) delete s.relisting;
        }
        s.retried = !!retry;
        if (advanceDate) {
          if (!recent) s.cursor = nextCursor;
          else if (nextRecent) s.recent = nextRecent;
          else {
            s.lastRecent = recent.through;
            delete s.recent;
          }
        }
        // Also the days before `through`, which wait like the others once it is
        // lowered.
        const days = {
          cursor: s.cursor,
          pass: s.pass,
          retries: [...retries, ...(s.parked ?? [])],
        };
        const held = s.holding;
        s.holding = holdBackfill(days) || undefined;
        if (days.cursor !== s.cursor) {
          s.cursor = days.cursor;
          const kept = new Set(days.retries);
          s.retries = retries.filter((r) => kept.has(r));
          s.parked = s.parked?.filter((r) => kept.has(r));
        }
        // Not for each day that works: others may fail for good.
        if (held && listing.listed && (!retry || !s.holding))
          retryUnlisted(s.retries, end);
        const goesOn = !!(resolved.recent && s.recent) || !!history();
        result.again ||= goesOn || s.retries.some((r) => r.due <= end);
        if (s.holding) s.error = HELD_BACKFILL;
        else if (!goesOn && s.retries.length)
          s.error = "Waiting to retry failed preparation";
      }
      await endTurn();
    } catch (e) {
      if (!(e instanceof r.TerminalError)) {
        retryable = true;
        throw e;
      }
      s.error = e.message;
      s.blockedUntil = (await ctx.date.now()) + retryMs;
      await saveProgress();
    } finally {
      // The fleet can take a minute to answer, and the site would idle.
      // Nothing is journaled before either call: after a rollback the
      // previous release has to be able to replay this turn.
      if (!retryable) {
        if (result.again && next && !deps.onHold()) deps.nextTurn(ctx, next);
        else deps.done(ctx, result);
      }
    }
  }

  return r.object({
    name: "SourceWorker",
    options: {
      inactivityTimeout: { minutes: 30 },
      abortTimeout: { hours: 2 },
      // A busy source takes many turns an hour, each with the whole plan in
      // every call it makes.
      journalRetention: { hours: 1 },
    },
    handlers: {
      status: r.handlers.object.shared(async (ctx: r.ObjectSharedContext) =>
        ctx.get<SourceWorkerStatus>("status"),
      ),
      advance: r.handlers.object.exclusive(
        { ingressPrivate: true },
        async (ctx: r.ObjectContext, input: SourceInput): Promise<void> =>
          runTurn(ctx, input, false),
      ),
      advanceBatched: r.handlers.object.exclusive(
        { ingressPrivate: true },
        async (ctx: r.ObjectContext, input: SourceInput): Promise<void> =>
          runTurn(ctx, input, true),
      ),
    },
  });
}
