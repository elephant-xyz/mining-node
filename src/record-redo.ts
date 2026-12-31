// Makes finished records again with the current scripts, only when an operator
// asks for it. A redo never touches the finished step or its published output
// until the new output is stored; what is still to do lives in `redos`.
import { setImmediate as breathe } from "node:timers/promises";
import * as r from "@restatedev/restate-sdk";
import {
  and,
  count,
  eq,
  inArray,
  isNotNull,
  isNull,
  lte,
  notInArray,
  or,
  sql,
  type SQL,
} from "drizzle-orm";
import { z } from "zod";
import {
  ArtifactIntegrityError,
  MissingArtifact,
  type ArtifactStore,
} from "./artifact-store.ts";
import { CATCH_UP_RUN, oneOf, updateCatchUp, type Tx } from "./catch-up.ts";
import {
  countyMigrated,
  isCurrentVersion,
  type CountyDb,
} from "./county-db.ts";
import {
  FULL_COMMIT_SHA,
  scriptsOf,
  type CountyPlan,
  type PinnedCountyPlan,
} from "./county-plan.ts";
import { records, redos, requests, sources, steps } from "./county-schema.ts";
import { retryGivenUp } from "./give-up.ts";
import {
  fail,
  REPROCESS_REQUEST_ID_RE,
  sourceConsumersFromPlan,
  transformConsumerId,
} from "./input-state.ts";
import { archiveRef } from "./input-cleanup.ts";
import { groupKey } from "./mortgage-publish.ts";
import {
  inactive,
  resolveLiveConfig,
  type LiveConfigDeps,
} from "./shared-publisher.ts";

/** Records looked at in one go: the database blocks the whole node meanwhile. */
const PAGE = 500;
const PROBLEMS_SHOWN = 100;

type RedoRow = typeof redos.$inferSelect;

/** Not redone yet, and no longer once the redo is stopped. */
const OPEN: RedoRow["status"][] = ["pending", "ready", "failed", "blocked"];

/** A step in one of these may still use the input ZIP, or waits for a fix. */
const UNDECIDED: (typeof steps.$inferSelect)["status"][] = [
  "ready",
  "running",
  "failed",
  "blocked",
];

const isRedo = (redo: Pick<RedoRow, "archiveId" | "consumerId">) =>
  and(
    eq(redos.archiveId, redo.archiveId),
    eq(redos.consumerId, redo.consumerId),
  );

const requestSchema = z
  .strictObject({
    requestId: z.string().regex(REPROCESS_REQUEST_ID_RE),
    county: z.string().min(1),
    owner: z.string().min(1),
    generation: z.int().min(1),
    configCommit: z.string().regex(FULL_COMMIT_SHA),
    transform: z.string().optional(),
    source: z.string().optional(),
    recordKeys: z.array(z.string().min(1)).min(1).max(1000).optional(),
  })
  .refine(
    (q) => (q.transform === undefined) !== (q.source === undefined),
    "Name either a transform or a source",
  );

export type RedoRequest = z.infer<typeof requestSchema>;

export type RedoPreview = {
  /** Records that are made again. */
  records: number;
  /** How many of them have to be downloaded again. */
  downloads: number;
  /** Left out: the input ZIP is gone and nothing can download it again. */
  withoutInput: number;
  /** Left out of a source redo: a reader has not finished the last download. */
  unfinished: number;
};

export type RedoResult = RedoPreview & {
  requestId: string;
  duplicate: boolean;
};

export type RedoStopResult = {
  requestId: string;
  duplicate: boolean;
  /** Outputs that keep their old version. */
  stopped: number;
};

/** What a request selects: these readers of these records. */
type Target = {
  redownload: boolean;
  consumerIds: string[];
  records: SQL;
};

function findTarget(plan: CountyPlan, q: RedoRequest): Target {
  if (q.source !== undefined) {
    if (!Object.hasOwn(plan.sources, q.source))
      fail(`Source ${q.source} is not in the active plan`, 404);
    const readers = sourceConsumersFromPlan(plan, q.source);
    const joined = readers.find((reader) => reader.kind === "assemble");
    if (joined)
      fail(
        `Source ${q.source} feeds the joined dataset ${joined.datasetId}: joins cannot be redone`,
        409,
      );
    return {
      redownload: true,
      consumerIds: readers.flatMap((reader) =>
        reader.kind === "transform"
          ? transformConsumerId(reader.datasetId, reader.transformId)
          : [],
      ),
      records: sql`r.source_id = ${q.source}`,
    };
  }
  const transform = q.transform!;
  if (!Object.hasOwn(plan.transforms, transform))
    fail(`Transform ${transform} is not in the active plan`, 404);
  const datasetId = plan.transforms[transform].dataset;
  const { assemble, sources } = plan.datasets[datasetId];
  return {
    redownload: false,
    consumerIds: [transformConsumerId(datasetId, transform)],
    records: assemble
      ? sql`r.dataset_id = ${datasetId}`
      : sql`r.source_id = ${sources[0]}`,
  };
}

/**
 * The site may have been asked for the same row more than once. Only the
 * newest completed answer counts, so an older one must not come after it.
 * On its own SQLite picks an index that reads the whole source per record.
 */
const isSuperseded = (record: string, consumerId: SQL) =>
  sql`EXISTS (
    SELECT 1 FROM records newer INDEXED BY records_source JOIN steps
      ON steps.archive_id = newer.archive_id
      AND steps.consumer_id = ${consumerId} AND steps.status = 'completed'
    WHERE newer.source_id = ${sql.raw(record)}.source_id
      AND newer.config_commit = ${sql.raw(record)}.config_commit
      AND newer.record_key = ${sql.raw(record)}.record_key
      AND (newer.registered_at, newer.archive_id)
        > (${sql.raw(record)}.registered_at, ${sql.raw(record)}.archive_id))`;

type Picked = {
  archiveId: string;
  consumerId: string;
  state: "ready" | "pending" | "lost" | "withoutInput" | "unfinished";
};

function checkRecordKeys(
  db: CountyDb,
  { configCommit }: CountyPlan,
  target: Target,
  recordKeys: string[],
) {
  const known = new Set(
    db
      .all<{ key: string }>(
        sql`SELECT r.record_key AS key FROM records r
          WHERE ${target.records} AND r.config_commit = ${configCommit}
            AND ${oneOf(sql`r.record_key`, recordKeys)}`,
      )
      .map(({ key }) => key),
  );
  const unknown = recordKeys.filter((key) => !known.has(key));
  if (unknown.length) fail("Unknown record keys: " + unknown.join(", "), 404);
}

/**
 * Named records that a transform rejected and whose input ZIP is gone although
 * nothing cleaned it up. No transform can ever read them, so a source redo
 * downloads them again under any config version. One that already waits for its
 * new ZIP still counts, so that repeating the start gives the same answer.
 */
async function lostInputs(
  db: CountyDb,
  artifacts: ArtifactStore,
  { configCommit }: CountyPlan,
  { source, recordKeys }: RedoRequest,
) {
  if (source === undefined || !recordKeys) return [];
  const has = (status: SQL) =>
    sql`EXISTS (SELECT 1 FROM ${steps}
      WHERE ${steps.archiveId} = ${records.archiveId} AND ${status})`;
  const candidates = db
    .select()
    .from(records)
    .where(
      and(
        eq(records.sourceId, source),
        eq(records.configCommit, configCommit),
        oneOf(records.recordKey, recordKeys),
        eq(records.kind, "source"),
        isNotNull(records.row),
        sql`NOT ${has(inArray(steps.status, UNDECIDED))}`,
        or(
          and(isNull(records.cleanupPhase), has(eq(steps.status, "rejected"))),
          and(
            eq(records.cleanupPhase, "deleted"),
            eq(records.cleanupAlreadyMissing, true),
            has(eq(steps.status, "pending")),
          ),
        ),
      ),
    )
    .all();
  const lost: string[] = [];
  for (const record of candidates) {
    const isLost =
      record.cleanupPhase === "deleted" ||
      (await artifacts.pathOf(archiveRef(record)).then(
        () => false,
        (e) => {
          if (e instanceof MissingArtifact) return true;
          // A damaged ZIP is still there to be looked at.
          if (e instanceof ArtifactIntegrityError) return false;
          throw e;
        },
      ));
    if (isLost) lost.push(record.archiveId);
  }
  return lost;
}

/** Lets the rejected steps of lost inputs wait for a new download. */
function awaitNewInput(tx: Tx, lost: Picked[], now: number) {
  const ids = lost.map(({ archiveId }) => archiveId);
  tx.update(steps)
    .set({
      status: "pending",
      attempts: 0,
      unknownAttempts: null,
      reason: null,
      lastError: null,
      retryAttempt: null,
      nextRetryAt: null,
      completedAt: null,
      updatedAt: now,
    })
    .where(
      and(
        sql`(${steps.archiveId}, ${steps.consumerId}) IN (
          SELECT value ->> 'archiveId', value ->> 'consumerId'
          FROM json_each(${JSON.stringify(lost)}))`,
        eq(steps.status, "rejected"),
      ),
    )
    .run();
  tx.update(records)
    .set({
      cleanupPhase: "deleted",
      cleanupAlreadyMissing: true,
      cleanupUpdatedAt: now,
    })
    .where(and(oneOf(records.archiveId, ids), isNull(records.cleanupPhase)))
    .run();
}

/**
 * Finished work made under another config version, page by page. The preview
 * and the redo both read it, so their numbers cannot differ. `use` runs in the
 * transaction that reads the page: records are stored in another thread.
 */
async function eachPicked(
  db: CountyDb,
  plan: CountyPlan,
  target: Target,
  recordKeys: string[] | undefined,
  lost: string[],
  behavior: "deferred" | "immediate",
  use: (page: Picked[], tx: Tx) => void,
) {
  if (recordKeys) checkRecordKeys(db, plan, target, recordKeys);
  const { configCommit } = plan;
  const scripts = scriptsOf(plan);
  // The commit is part of a download's place: artifacts/v1/<fips>/<commit>/...
  const old = target.redownload
    ? sql`coalesce(r.fetched_commit, substr(r.location, 20, 40)) <> ${scripts}`
    : sql`s.status IN ('completed', 'skipped') AND coalesce(s.made_commit, s.config_commit) <> ${scripts}`;
  const unfinished = target.redownload
    ? sql`WHEN EXISTS (SELECT 1 FROM steps o WHERE o.archive_id = r.archive_id
        AND o.status NOT IN ('completed', 'skipped')) THEN 'unfinished'`
    : sql`WHEN r.cleanup_phase IS NULL THEN 'ready'`;
  // Read again here: the record may have changed since its file was looked for.
  const isLost = sql`(${oneOf(sql`r.archive_id`, lost)}
    AND NOT EXISTS (SELECT 1 FROM steps o WHERE o.archive_id = r.archive_id
      AND ${inArray(sql`o.status`, UNDECIDED)}))`;
  const last =
    db.get<{ id: number | null }>(sql`SELECT max(rowid) AS id FROM records`)
      ?.id ?? 0;
  for (let from = 0; from < last; from += PAGE) {
    const page = sql`
      SELECT r.archive_id AS archiveId, s.consumer_id AS consumerId,
        CASE WHEN ${isLost} THEN 'lost' ${unfinished}
          WHEN r.kind = 'source' AND r.row IS NOT NULL THEN 'pending'
          ELSE 'withoutInput' END AS state
      FROM records r JOIN steps s ON s.archive_id = r.archive_id
      WHERE r.rowid > ${from} AND r.rowid <= ${from + PAGE}
        AND +r.config_commit = ${configCommit} AND +${target.records}
        AND ${inArray(sql`s.consumer_id`, target.consumerIds)}
        ${recordKeys ? sql`AND ${oneOf(sql`r.record_key`, recordKeys)}` : sql``}
        AND CASE WHEN ${isLost} THEN s.status IN ('rejected', 'pending') ELSE ${old} END
        AND NOT ${isSuperseded("r", sql`s.consumer_id`)}`;
    db.transaction((tx) => use(tx.all<Picked>(page), tx), { behavior });
    await breathe();
  }
}

function tally(counts: RedoPreview, page: Picked[]) {
  const seen = new Set<string>();
  for (const { archiveId, state } of page) {
    // A record's rows share a page and a state.
    if (seen.has(archiveId)) continue;
    seen.add(archiveId);
    if (state === "withoutInput" || state === "unfinished") counts[state]++;
    else {
      counts.records++;
      if (state !== "ready") counts.downloads++;
    }
  }
}

const nothing = (): RedoPreview => ({
  records: 0,
  downloads: 0,
  withoutInput: 0,
  unfinished: 0,
});

async function preview(
  db: CountyDb,
  artifacts: ArtifactStore,
  plan: CountyPlan,
  q: RedoRequest,
) {
  const counts = nothing();
  const target = findTarget(plan, q);
  const lost = await lostInputs(db, artifacts, plan, q);
  await eachPicked(db, plan, target, q.recordKeys, lost, "deferred", (page) =>
    tally(counts, page),
  );
  return counts;
}

/** `releaseInput` for many records at once. */
function releaseInputs(tx: Tx, archiveIds: string[], now: number) {
  tx.update(records)
    .set({ cleanupPhase: "deleting", cleanupUpdatedAt: now })
    .where(
      and(
        oneOf(records.archiveId, archiveIds),
        isNull(records.cleanupPhase),
        sql`NOT EXISTS (SELECT 1 FROM ${redos}
          WHERE ${redos.archiveId} = ${records.archiveId}
            AND ${notInArray(redos.status, ["pending", "skipped"])})`,
        sql`NOT EXISTS (SELECT 1 FROM ${steps}
          WHERE ${steps.archiveId} = ${records.archiveId}
            AND ${notInArray(steps.status, ["completed", "skipped"])})`,
      ),
    )
    .run();
}

function checkVersion(db: CountyDb | Tx, plan: CountyPlan) {
  if (!isCurrentVersion(db, plan))
    fail(
      "The county is switching to another config version, ask again with that one",
      409,
    );
}

/** Queues the picked records. Safe to repeat: what is redone is not picked. */
async function startRedo(
  db: CountyDb,
  artifacts: ArtifactStore,
  plan: CountyPlan,
  q: RedoRequest,
  now: number,
) {
  const counts = nothing();
  const target = findTarget(plan, q);
  const queue = (page: Picked[], tx: Tx) => {
    tally(counts, page);
    const lost = page.filter(({ state }) => state === "lost");
    if (lost.length) {
      checkVersion(tx, plan);
      awaitNewInput(tx, lost, now);
      updateCatchUp(
        tx,
        plan.configCommit,
        lost.map(({ archiveId }) => archiveId),
      );
    }
    const queued = page.filter(
      ({ state }) => state === "ready" || state === "pending",
    );
    if (!queued.length) return;
    checkVersion(tx, plan);
    const ids = queued.map(({ archiveId }) => archiveId);
    // Anything left from an earlier try starts afresh. New downloads also
    // end the redos that still wanted the old ones.
    if (target.redownload)
      tx.delete(redos).where(oneOf(redos.archiveId, ids)).run();
    tx.run(sql`
      INSERT OR REPLACE INTO redos (archive_id, consumer_id, status, updated_at)
      SELECT value ->> 'archiveId', value ->> 'consumerId', value ->> 'state', ${now}
      FROM json_each(${JSON.stringify(queued)})`);
    if (target.redownload) releaseInputs(tx, ids, now);
    updateCatchUp(tx, plan.configCommit, ids);
  };
  const lost = await lostInputs(db, artifacts, plan, q);
  await eachPicked(db, plan, target, q.recordKeys, lost, "immediate", queue);
  return counts;
}

/** Forgets what was not redone yet. Failures stay listed until the next redo. */
async function stopRedo(
  db: CountyDb,
  plan: CountyPlan,
  q: RedoRequest,
  now: number,
) {
  if (q.recordKeys) fail("A stop covers the whole transform or source", 400);
  const { consumerIds } = findTarget(plan, q);
  let stopped = 0;
  for (;;) {
    const ids = db.transaction(
      (tx) => {
        checkVersion(tx, plan);
        const open = tx
          .select({ rowid: sql`rowid` })
          .from(redos)
          .where(
            and(
              inArray(redos.consumerId, consumerIds),
              inArray(redos.status, OPEN),
            ),
          )
          .limit(PAGE);
        const gone = tx
          .delete(redos)
          .where(inArray(sql`rowid`, open))
          .returning({ id: redos.archiveId })
          .all()
          .map(({ id }) => id);
        releaseInputs(tx, gone, now);
        updateCatchUp(tx, plan.configCommit, gone);
        return gone;
      },
      { behavior: "immediate" },
    );
    if (!ids.length) return { stopped };
    stopped += ids.length;
    await breathe();
  }
}

export type RedoStatus = {
  /** Outputs still to be made again. Their records count as finished. */
  remaining: number;
  /** The same per transform, with what could not be redone. */
  transforms: Record<string, Partial<Record<RedoRow["status"], number>>>;
  /** The first few that need a look; the old output is still in use. */
  problems: (Pick<RedoRow, "consumerId" | "status" | "reason" | "lastError"> & {
    archiveId: string;
    recordKey: string;
  })[];
};

function redoStatus(db: CountyDb): RedoStatus {
  const status: RedoStatus = { remaining: 0, transforms: {}, problems: [] };
  const counted = db
    .select({
      consumerId: redos.consumerId,
      status: redos.status,
      count: count(),
    })
    .from(redos)
    .groupBy(redos.consumerId, redos.status)
    .all();
  for (const row of counted) {
    (status.transforms[row.consumerId] ??= {})[row.status] = row.count;
    if (OPEN.includes(row.status)) status.remaining += row.count;
  }
  const problem = {
    archiveId: redos.archiveId,
    recordKey: records.recordKey,
    consumerId: redos.consumerId,
    status: redos.status,
    reason: redos.reason,
    lastError: redos.lastError,
  };
  const failed = db
    .select(problem)
    .from(redos)
    .innerJoin(records, eq(records.archiveId, redos.archiveId))
    .where(
      and(
        // Every transform there is, so that this can use the index.
        inArray(
          redos.consumerId,
          counted.map((row) => row.consumerId),
        ),
        inArray(redos.status, ["blocked", "rejected", "skipped", "failed"]),
      ),
    )
    .limit(PROBLEMS_SHOWN)
    .all();
  // Downloads that failed. A cross join keeps this order, which only reads the
  // failed ones; SQLite would rather go through all redos.
  const failedDownloads = db
    .select({ ...problem, lastError: requests.lastError })
    .from(sources)
    .crossJoin(requests)
    .crossJoin(redos)
    .crossJoin(records)
    .where(
      and(
        eq(requests.sourceId, sources.sourceId),
        eq(requests.configCommit, sources.configCommit),
        eq(requests.runId, CATCH_UP_RUN),
        isNotNull(requests.nextRetryAt),
        eq(redos.archiveId, requests.archiveId),
        eq(redos.status, "pending"),
        eq(records.archiveId, redos.archiveId),
      ),
    )
    .limit(PROBLEMS_SHOWN)
    .all();
  status.problems = [...failed, ...failedDownloads].slice(0, PROBLEMS_SHOWN);
  return status;
}

/**
 * Redos that can run now, for these transforms only. The feeder asks for them
 * once it finds nothing else to do, so they never hold up a new record. A
 * blocked redo holds up the other redos of its transform.
 */
export function dueRedos(
  db: CountyDb | Tx,
  { configCommit }: CountyPlan,
  transforms: { consumerId: string }[],
  now: number,
  {
    limit = -1,
    archiveId,
    running = [],
  }: { limit?: number; archiveId?: string; running?: string[] } = {},
) {
  // Mostly there are none, and this runs several times for every record.
  if (!db.get(sql`SELECT 1 FROM redos LIMIT 1`)) return [];
  const consumerIds = transforms.map((t) => t.consumerId);
  const blocked = db
    .selectDistinct({ id: redos.consumerId })
    .from(redos)
    .where(
      and(inArray(redos.consumerId, consumerIds), eq(redos.status, "blocked")),
    )
    .all()
    .map(({ id }) => id);
  const due = [
    eq(redos.status, "ready"),
    and(eq(redos.status, "failed"), lte(redos.nextRetryAt, now)),
  ];
  const excludeRunning = running.length
    ? sql`${redos.archiveId} NOT IN (SELECT value FROM json_each(${JSON.stringify(running)}))`
    : undefined;
  // One small query per status and transform, so each is a plain index lookup.
  return consumerIds
    .filter((id) => !blocked.includes(id))
    .flatMap((id) =>
      due.flatMap((isDue) =>
        db
          .select({
            archiveId: records.archiveId,
            runs: records.runs,
            consumerId: redos.consumerId,
          })
          .from(redos)
          .innerJoin(records, eq(records.archiveId, redos.archiveId))
          .where(
            and(
              eq(redos.consumerId, id),
              isDue,
              archiveId ? eq(redos.archiveId, archiveId) : undefined,
              excludeRunning,
              eq(records.configCommit, configCommit),
            ),
          )
          .limit(limit)
          .all(),
      ),
    );
}

/**
 * The redo a result belongs to. None if it was stopped, waits for a new
 * download by now, or is out of date.
 */
export function openRedo(tx: Tx, archiveId: string, consumerId: string) {
  const redo = tx
    .select()
    .from(redos)
    .where(isRedo({ archiveId, consumerId }))
    .get();
  if (!redo || redo.status === "pending") return;
  const superseded = tx.get(sql`
    SELECT 1 FROM records WHERE archive_id = ${archiveId}
      AND ${isSuperseded("records", sql`${consumerId}`)}`);
  if (!superseded) return redo;
  tx.delete(redos).where(isRedo(redo)).run();
}

/**
 * Saves how a redo went, in the transaction that stores its output. A new
 * output replaces the old one; anything else leaves the old one in place.
 */
export function storeRedo(
  tx: Tx,
  redo: RedoRow,
  after: Partial<typeof steps.$inferInsert>,
  scriptsCommit?: string,
) {
  const step = and(
    eq(steps.archiveId, redo.archiveId),
    eq(steps.consumerId, redo.consumerId),
  );
  const { completedAt: _completedAt, ...attempt } = after;
  const before = tx.select().from(steps).where(step).get()?.status;
  if (
    after.status === "completed" ||
    (after.status === "skipped" && before !== "completed")
  ) {
    tx.update(steps)
      .set({ ...after, madeCommit: scriptsCommit ?? null })
      .where(step)
      .run();
    tx.delete(redos).where(isRedo(redo)).run();
  } else
    tx.update(redos)
      .set(attempt as Partial<RedoRow>)
      .where(isRedo(redo))
      .run();
}

type Deps = LiveConfigDeps & {
  root: string;
  artifacts: ArtifactStore;
  countyDb: (fips: string) => CountyDb;
  readPinnedPlan: (
    ctx: r.ObjectSharedContext,
    countyName: string,
  ) => Promise<PinnedCountyPlan | null>;
};

/**
 * Runs `work` on the plan's records. While the county moves to another config
 * version, some of them are already out of reach.
 */
async function inVersion<T>(
  db: CountyDb,
  plan: CountyPlan,
  work: () => Promise<T>,
): Promise<T> {
  checkVersion(db, plan);
  const result = await work();
  checkVersion(db, plan);
  return result;
}

type Recorded<T> = { request: string; result: T };

export function recordRedo(deps: Deps) {
  /** Checks the request against the live assignment, like a reprocess does. */
  async function admit(ctx: r.ObjectSharedContext, raw: unknown) {
    const parsed = requestSchema.safeParse(raw);
    if (!parsed.success)
      fail("Invalid redo request: " + parsed.error.issues[0]?.message, 400);
    const request = parsed.data;
    const fips = ctx.key;
    if (
      !(await ctx.run("is-migrated", async () =>
        countyMigrated(deps.root, fips),
      ))
    )
      fail(`County ${fips} has not been moved to its database yet`, 503);
    const pinned = await deps.readPinnedPlan(ctx, request.county);
    if (!pinned) fail(`Active plan missing for ${request.county}`, 409);
    const { plan } = pinned;
    if (plan.fips !== fips)
      fail(`County ${request.county} is ${plan.fips}, not ${fips}`, 409);
    if (scriptsOf(plan) !== request.configCommit)
      fail(
        `The active config version is ${scriptsOf(plan)}, not ${request.configCommit}`,
        409,
      );
    const [consumerId] = findTarget(plan, request).consumerIds;
    const group = Object.keys(plan.publications).find((name) =>
      plan.publications[name].includes(consumerId.split(":")[2]),
    )!;
    const live = await ctx.run("read-assignment", () =>
      resolveLiveConfig(deps, fips, groupKey(group)).catch(() =>
        inactive("Invalid node configuration"),
      ),
    );
    if (!live.ok) fail(live.reason, 403);
    const { entryName, config, fingerprint } = live.match;
    if (entryName !== request.county)
      fail(`County ${request.county} does not own ${fips}/${group}`, 403);
    if (config.owner !== request.owner) fail("County owner mismatch", 403);
    if (config.generation !== request.generation)
      fail("County generation mismatch", 403);
    if (fingerprint !== pinned.fingerprint)
      fail(`Active plan is outdated for ${request.county}`, 409);
    return { request, plan, db: deps.countyDb(fips) };
  }

  /** Runs an action once per requestId. */
  async function once<T>(
    ctx: r.ObjectContext,
    action: "start" | "stop" | "retry-given-up",
    raw: RedoRequest,
    work: (
      db: CountyDb,
      plan: CountyPlan,
      q: RedoRequest,
      now: number,
    ) => Promise<T>,
  ): Promise<T & { requestId: string; duplicate: boolean }> {
    const { request, plan, db } = await admit(ctx, raw);
    const { requestId } = request;
    const text = JSON.stringify([action, request]);
    const key = "request:" + requestId;
    const known = await ctx.get<Recorded<T>>(key);
    if (known && known.request !== text)
      fail("Conflicting reuse of requestId: " + requestId, 409);
    if (known) return { ...known.result, requestId, duplicate: true };
    const now = await ctx.date.now();
    const result = await ctx.run(action, () =>
      inVersion(db, plan, () => work(db, plan, request, now)),
    );
    ctx.set(key, { request: text, result } satisfies Recorded<T>);
    return { ...result, requestId, duplicate: false };
  }

  return r.object({
    name: "RecordRedo",
    options: {
      // A large county takes a while in one step.
      inactivityTimeout: { minutes: 30 },
      abortTimeout: { hours: 2 },
    },
    handlers: {
      status: r.handlers.object.shared(
        async (ctx: r.ObjectSharedContext): Promise<RedoStatus | null> =>
          ctx.run("status", async () =>
            countyMigrated(deps.root, ctx.key)
              ? redoStatus(deps.countyDb(ctx.key))
              : null,
          ),
      ),
      preview: r.handlers.object.shared(
        async (
          ctx: r.ObjectSharedContext,
          input: RedoRequest,
        ): Promise<RedoPreview> => {
          const { request, plan, db } = await admit(ctx, input);
          return ctx.run("preview", () =>
            inVersion(db, plan, () =>
              preview(db, deps.artifacts, plan, request),
            ),
          );
        },
      ),
      start: r.handlers.object.exclusive(
        (ctx: r.ObjectContext, input: RedoRequest): Promise<RedoResult> =>
          once(ctx, "start", input, (db, plan, q, now) =>
            startRedo(db, deps.artifacts, plan, q, now),
          ),
      ),
      stop: r.handlers.object.exclusive(
        (ctx: r.ObjectContext, input: RedoRequest): Promise<RedoStopResult> =>
          once(ctx, "stop", input, stopRedo),
      ),
      /** Downloads that a source had given up, see src/give-up.ts. */
      retryGivenUp: r.handlers.object.exclusive(
        (ctx: r.ObjectContext, input: RedoRequest) =>
          once(ctx, "retry-given-up", input, async (db, plan, q) => {
            if (q.source === undefined) fail("Name a source", 400);
            return {
              records: retryGivenUp(
                db,
                plan.configCommit,
                [q.source!],
                q.recordKeys,
              ),
            };
          }),
      ),
    },
  });
}
