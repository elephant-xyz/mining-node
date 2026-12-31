// Adopting another configuration version keeps a county's progress: whatever is
// finished stays finished, whatever is not goes on with the new configuration.
//
// Mostly only scripts change. Then all rows stay as they are, and the plan names
// two versions: the one the rows are under and the one whose scripts run.
//
// Otherwise the rows move to the new version, since all work is found by it. For
// millions of rows that takes an hour, and the county stands still meanwhile.
//
// Sources, datasets and transforms are matched by their id in the plan. Rows of
// ids that are not in the plan stay where they are, until the id comes back.
//
// A crash can stop this anywhere: running it again finishes it. Each source and
// each joined dataset moves its own row last, since that row tells which
// version to continue from.
import { once } from "node:events";
import { isDeepStrictEqual } from "node:util";
import { setTimeout } from "node:timers/promises";
import {
  isMainThread,
  parentPort,
  Worker,
  workerData,
} from "node:worker_threads";
import {
  and,
  eq,
  exists,
  gt,
  gte,
  inArray,
  isNull,
  like,
  lt,
  max,
  min,
  ne,
  or,
  sql,
  type SQL,
} from "drizzle-orm";
import { alias, type AnySQLiteColumn } from "drizzle-orm/sqlite-core";
import { oneOf, updateCatchUp, type Tx } from "./catch-up.ts";
import {
  countyMigrated,
  isCurrentVersion,
  openCountyDb,
  setScripts,
  syncCountyDb,
  threadsMayWrite,
  type CountyDb,
  type CountyDbs,
} from "./county-db.ts";
import { scriptsOf, type CountyPlan } from "./county-plan.ts";
import { retryGivenUp } from "./give-up.ts";
import {
  county,
  datasets,
  publications,
  records,
  requests,
  sources,
  steps,
} from "./county-schema.ts";
import { errText } from "./dataset-dispatch.ts";
import {
  buildConsumer,
  datasetsForSource,
  sourceConsumersFromPlan,
  transformConsumerId,
  type ArchiveConsumer,
  type ConsumerStatus,
} from "./input-state.ts";

/** Rows per transaction: other writers of the county wait while one runs. */
const CHUNK = 250;

// Several versions can hold the same record. One of them goes on, the others
// are kept under a name no version has.
const REPLACED = "replaced:";
const replaced = (commit: string) => REPLACED + commit;
// Commits are hex, so they all sort before it.
const isActive = (commit: AnySQLiteColumn) => lt(commit, REPLACED);

/** A range, since LIKE cannot use the index. */
const isBulk = (runId: AnySQLiteColumn) =>
  and(gte(runId, "bulk-"), lt(runId, "bulk."))!;

/** The versions these rows are under. One index lookup each, not a scan. */
function versionsOf(
  db: CountyDb,
  table: typeof records | typeof requests | typeof publications,
  version: AnySQLiteColumn,
  owner: SQL,
) {
  const versions: string[] = [];
  for (;;) {
    const next = db
      .select({ commit: min(version) })
      .from(table)
      .where(and(owner, isActive(version), gt(version, versions.at(-1) ?? "")))
      .get()?.commit;
    if (!next) return versions;
    versions.push(next as string);
  }
}

type Move = { db: CountyDb; to: string; now: number; chunk: number };

type SwitchInput = {
  root: string;
  plan: CountyPlan;
  previous?: CountyPlan;
  /** Moves all rows: another change was begun before and is not pinned. */
  full?: boolean;
};

/**
 * Switches counties in the background, since a large one takes minutes. Each
 * has a thread of its own, or the downloads of all counties would wait for it.
 * Ask again with the same plan until it answers with the one to go on with; a
 * failure is thrown once and the next call starts over.
 */
export function configSwitcher(root: string) {
  const switching = new Map<
    string,
    { plan: string; done: Promise<CountyPlan> }
  >();
  return async (
    plan: CountyPlan,
    previous?: CountyPlan,
    full?: boolean,
  ): Promise<CountyPlan | null> => {
    const { fips } = plan;
    if (!countyMigrated(root, fips)) return plan;
    const wanted = JSON.stringify(plan);
    let job = switching.get(fips);
    if (job?.plan !== wanted) {
      job = { plan: wanted, done: run(job?.done) };
      job.done.catch(() => {}); // Told to the next caller.
      switching.set(fips, job);
    }
    let finished = true;
    try {
      return await Promise.race([
        job.done,
        setTimeout(1000, null, { ref: false }).then((none) => {
          finished = false;
          return none;
        }),
      ]);
    } finally {
      if (finished && switching.get(fips) === job) switching.delete(fips);
    }

    /** Two switches of one county never run at the same time. */
    async function run(earlier?: Promise<CountyPlan>): Promise<CountyPlan> {
      await earlier?.catch(() => {});
      const db = openCountyDb(root, fips);
      try {
        // Starting a thread takes longer than moving a few rows.
        const isSmall = [records, requests].every(
          (t) => lastRow(db, t) <= CHUNK,
        );
        if (isSmall || !threadsMayWrite())
          return await switchPlan(db, plan, previous, full);
      } finally {
        db.$client.close();
      }
      const switchCounty: SwitchInput = { root, plan, previous, full };
      const worker = new Worker(new URL(import.meta.url), {
        workerData: { switchCounty },
      });
      let next: CountyPlan | undefined;
      worker.once("message", (answer) => (next = answer));
      await once(worker, "exit");
      if (!next) throw Error("The switch was stopped");
      return next;
    }
  };
}

const lastRow = (db: CountyDb, table: typeof records | typeof requests) =>
  db
    .select({ rowid: sql`max(rowid)`.mapWith(Number) })
    .from(table)
    .get()!.rowid;

/**
 * Whether a county's work can still be under several versions, or an earlier
 * release changed its plan and left the row of other scripts behind.
 */
export function neverAdopted(
  { migrated, get }: Pick<CountyDbs, "migrated" | "get">,
  plan: CountyPlan,
) {
  const { fips } = plan;
  try {
    if (!migrated(fips)) return false;
    const db = get(fips);
    return (
      !db.select().from(county).get()?.configCommit ||
      !isCurrentVersion(db, plan)
    );
  } catch (e) {
    // Going on might fetch old work again. The switch reports what is wrong and
    // holds this county only; repeating it changes nothing.
    console.error(fips, "never-adopted", errText(e));
    return true;
  }
}

/** Switches to a plan. Returns it with the version that the rows are under. */
export async function switchPlan(
  db: CountyDb,
  plan: CountyPlan,
  previous?: CountyPlan,
  full?: boolean,
): Promise<CountyPlan> {
  // Every row is looked up by a random id, so the default 2 MB would read the
  // same pages from disk over and over. Gone when the caller closes `db`.
  db.run(sql`PRAGMA cache_size = -262144`);
  if (!previous || full || !rowsCanStay(db, plan, previous)) {
    await adoptConfig(db, plan, previous);
    return plan;
  }
  const { configCommit } = previous;
  const next = { ...plan, configCommit };
  if (plan.configCommit !== configCommit)
    next.scriptsCommit = plan.configCommit;
  // From here on, calls that still carry other scripts do nothing.
  db.transaction((tx) => setScripts(tx, next));
  if (scriptsOf(next) !== scriptsOf(previous)) await tryStoppedAgain(db, next);
  // Now it must stay: the caller goes on with the new version.
  await syncCountyDb(db);
  return next;
}

/**
 * Whether all rows are under the previous plan's version and fit the new one.
 * New sources, and what reads only them, start without any row.
 */
function rowsCanStay(db: CountyDb, plan: CountyPlan, previous: CountyPlan) {
  const { configCommit, scriptsCommit } = previous;
  // The first move after the migration is to the plan that is pinned already.
  if (plan.configCommit === configCommit && !scriptsCommit) return false;
  if (db.select().from(county).get()?.configCommit !== configCommit)
    return false;
  const added = Object.keys(plan.sources).filter(
    (id) => !Object.hasOwn(previous.sources, id),
  );
  const addedDatasets = Object.keys(plan.datasets).filter((id) =>
    plan.datasets[id].sources.every((source) => added.includes(source)),
  );
  const addedTransforms = Object.keys(plan.transforms).filter((id) =>
    addedDatasets.includes(plan.transforms[id].dataset),
  );
  const without = <T>(all: Record<string, T>, ids: string[]) =>
    Object.fromEntries(Object.entries(all).filter(([id]) => !ids.includes(id)));
  const kept = {
    ...plan,
    sources: without(plan.sources, added),
    datasets: without(plan.datasets, addedDatasets),
    transforms: without(plan.transforms, addedTransforms),
    publications: Object.fromEntries(
      Object.entries(plan.publications).map(([group, ids]) => [
        group,
        ids.filter((id) => !addedTransforms.includes(id)),
      ]),
    ),
  };
  const workOf = (p: CountyPlan) => [
    Object.fromEntries(
      Object.entries(p.sources).map(([id, { mode, host }]) => [
        id,
        mode + host,
      ]),
    ),
    p.datasets,
    p.transforms,
    p.publications,
    p.publicationIdentities,
    p.rankedGroups?.toSorted(),
  ];
  if (!isDeepStrictEqual(workOf(kept), workOf(previous))) return false;
  if (!added.length) return true;
  // What an older plan had by one of these names has rows under its version.
  const consumerIds = addedTransforms.map((id) =>
    transformConsumerId(plan.transforms[id].dataset, id),
  );
  return !(
    [records, requests, sources].some((t) =>
      db.$count(t, inArray(t.sourceId, added)).sync(),
    ) ||
    db.$count(datasets, inArray(datasets.datasetId, addedDatasets)).sync() ||
    db.$count(steps, inArray(steps.consumerId, consumerIds)).sync()
  );
}

/** New scripts may be the fix for whatever failed. */
async function tryStoppedAgain(db: CountyDb, plan: CountyPlan) {
  const consumerIds = Object.entries(plan.transforms).map(([id, { dataset }]) =>
    transformConsumerId(dataset, id),
  );
  const stopped = db
    .select({ rowid: sql`rowid`.mapWith(Number) })
    .from(steps)
    .where(
      and(
        eq(steps.configCommit, plan.configCommit),
        inArray(steps.consumerId, consumerIds),
        inArray(steps.status, STOPPED),
      ),
    )
    .orderBy(sql`rowid`)
    .all()
    .map(({ rowid }) => rowid);
  // The source takes them once nothing else is left to download.
  retryGivenUp(db, plan.configCommit, Object.keys(plan.sources));
  let at = 0;
  await inChunks({ db }, (tx) => {
    const page = stopped.slice(at, (at += CHUNK));
    tryAgain(tx, oneOf(sql`rowid`, page), Date.now());
    return { done: at >= stopped.length };
  });
  // A join that is reading or storing goes on: its inputs are the same.
  db.update(datasets)
    .set({ status: "ready", job: null, snapshotCounts: null, lastError: null })
    .where(
      and(
        eq(datasets.configCommit, plan.configCommit),
        inArray(datasets.datasetId, Object.keys(plan.datasets)),
        eq(datasets.status, "failed"),
      ),
    )
    .run();
}

export async function adoptConfig(
  db: CountyDb,
  plan: CountyPlan,
  previous?: CountyPlan,
  chunk = CHUNK,
) {
  const move = { db, to: plan.configCommit, now: Date.now(), chunk };
  // From here on, calls that still carry another version do nothing.
  db.transaction((tx) => {
    tx.update(county).set({ configCommit: move.to }).run();
    setScripts(tx, plan);
  });
  // First, so that new outputs line up behind the ones that are there.
  for (const group of Object.keys(plan.publications))
    await moveOutputs(move, group, previous);
  for (const sourceId of Object.keys(plan.sources))
    await moveSource(move, plan, previous, sourceId);
  for (const [datasetId, { assemble }] of Object.entries(plan.datasets))
    if (assemble) await moveJoin(move, plan, previous, datasetId);
  // Rows that were under this version already did not move.
  if (previous && scriptsOf(previous) !== scriptsOf(plan))
    await tryStoppedAgain(db, plan);
  // Now it must stay: the caller goes on with the new version.
  await syncCountyDb(db);
}

/** Runs `work` in transactions of its own until it says that it is done. */
async function inChunks(
  { db }: Pick<Move, "db">,
  work: (tx: Tx) => { done: boolean },
): Promise<void> {
  for (;;) {
    const start = performance.now();
    if (db.transaction(work, { behavior: "immediate" }).done) return;
    // The main thread stands still while it waits for the lock, so leave the
    // lock free for as long as it was held.
    await setTimeout(performance.now() - start);
  }
}

/** The row to continue from: a move already finished, or the version in use. */
function continueFrom<T extends { configCommit: string }>(
  rows: T[],
  to: string,
  previous: CountyPlan | undefined,
  usedAt: (row: T) => number,
): T | undefined {
  return (
    rows.find((row) => row.configCommit === to) ??
    rows.find((row) => row.configCommit === previous?.configCommit) ??
    rows.toSorted((a, b) => usedAt(b) - usedAt(a))[0]
  );
}

async function moveSource(
  move: Move,
  plan: CountyPlan,
  previous: CountyPlan | undefined,
  sourceId: string,
) {
  const { db, to, now } = move;
  const ofSource = eq(records.sourceId, sourceId);
  const rows = db
    .select()
    .from(sources)
    .where(and(eq(sources.sourceId, sourceId), isActive(sources.configCommit)))
    .all();
  const lastFetch = ({ configCommit }: { configCommit: string }) =>
    db
      .select({ at: max(records.registeredAt) })
      .from(records)
      .where(and(ofSource, eq(records.configCommit, configCommit)))
      .get()?.at ?? 0;
  const current = continueFrom(rows, to, previous, lastFetch);
  const from = current?.configCommit;

  const readers = sourceConsumersFromPlan(plan, sourceId);
  await moveRecords(
    move,
    ofSource,
    from,
    readers.map((spec) => buildConsumer(spec, now)),
  );

  const { mode, host } = plan.sources[sourceId];
  const listedOn = current?.progress.host ?? previous?.sources[sourceId]?.host;
  const listsAgain =
    from !== to &&
    mode !== "bulk" &&
    ((listedOn && listedOn !== host) ||
      (current?.progress.mode ?? mode) !== mode);
  await moveRequests(move, sourceId, listsAgain ? undefined : from);

  if (!current) return;
  const { expected, prepared } = current.progress;
  const progress = {
    ...(listsAgain
      ? // Until all is listed once more, rows that have a record are skipped.
        { sourceId, expected, prepared, relisting: true }
      : current.progress),
    mode,
    host,
    configCommit: to,
  };
  db.transaction(
    (tx) => {
      keepOne(tx, sources, eq(sources.sourceId, sourceId), rows, current, to);
      tx.update(sources)
        .set({ progress })
        .where(
          and(eq(sources.sourceId, sourceId), eq(sources.configCommit, to)),
        )
        .run();
    },
    { behavior: "immediate" },
  );
}

/** Moves the row of the version to continue from, and sets the others aside. */
function keepOne<T extends { configCommit: string }>(
  tx: Tx,
  table: typeof sources | typeof datasets,
  owner: SQL,
  rows: T[],
  current: T,
  to: string,
) {
  for (const row of [...rows.filter((r) => r !== current), current]) {
    const { configCommit } = row;
    if (configCommit !== to)
      tx.run(sql`
        UPDATE OR REPLACE ${table}
        SET config_commit = ${row === current ? to : replaced(configCommit)}
        WHERE ${owner} AND config_commit = ${configCommit}`);
  }
}

/**
 * Moves the records of one source or joined dataset, and gives each of them a
 * step per planned reader. `from` is the version to continue from: records of
 * other versions only fill in what it does not have.
 */
async function moveRecords(
  move: Move,
  owner: SQL,
  from: string | undefined,
  readers: ArchiveConsumer[],
) {
  const { db, to, now } = move;
  const versions = versionsOf(db, records, records.configCommit, owner).sort(
    (a, b) => Number(b === from) - Number(a === from),
  );
  for (const version of versions) {
    const end = lastRow(db, records);
    // In the order they were stored, which reads the disk least.
    let start = 0;
    await inChunks(move, (tx) => {
      const page = tx.all<{ key: string; run: string; archiveId: string }>(sql`
        SELECT record_key AS key, run_id AS run, archive_id AS archiveId
        FROM ${records} NOT INDEXED
        WHERE rowid > ${start} AND rowid <= ${start + move.chunk}
          AND ${owner} AND ${eq(records.configCommit, version)}`);
      start += move.chunk;
      const done = start >= end;
      if (!page.length) return { done };

      let moving = page;
      if (version !== from && version !== to) {
        const known = new Set(
          tx
            .select({ key: records.recordKey })
            .from(records)
            .where(
              and(
                owner,
                eq(records.configCommit, to),
                oneOf(
                  records.recordKey,
                  page.map(({ key }) => key),
                ),
              ),
            )
            .all()
            .map(({ key }) => key),
        );
        // A bulk source has one file, whose key names the version it is from.
        const isBulkRun = ({ run }: { run: string }) => run.startsWith("bulk-");
        const hasFile =
          page.some(isBulkRun) &&
          tx
            .select({ one: sql`1` })
            .from(records)
            .where(
              and(owner, eq(records.configCommit, to), isBulk(records.runId)),
            )
            .limit(1)
            .get();
        const isDouble = (row: (typeof page)[number]) =>
          known.has(row.key) || (!!hasFile && isBulkRun(row));
        moving = page.filter((row) => !isDouble(row));
        const doubles = page.filter(isDouble).map(idOf);
        for (const table of [records, steps, requests])
          tx.update(table)
            .set({ configCommit: replaced(version) })
            .where(oneOf(table.archiveId, doubles))
            .run();
      }
      const ids = moving.map(idOf);
      for (const table of [records, requests])
        tx.update(table)
          .set({ configCommit: to })
          .where(and(oneOf(table.archiveId, ids), ne(table.configCommit, to)))
          .run();
      for (const reader of readers) moveSteps(tx, to, ids, reader, now);
      updateCatchUp(tx, to, ids);
      return { done };
    });
  }
}

const idOf = ({ archiveId }: { archiveId: string }) => archiveId;

const STOPPED: ConsumerStatus[] = ["failed", "blocked", "rejected"];

/**
 * The change may be the fix for what went wrong. Failed steps stay due retries,
 * which do not wait behind new records as old rejects do.
 */
function tryAgain(
  tx: Tx,
  which: SQL | undefined,
  now: number,
  planned?: Partial<typeof steps.$inferInsert>,
) {
  tx.update(steps)
    .set({
      ...planned,
      status: sql`CASE ${steps.status} WHEN 'failed' THEN 'failed' ELSE 'ready' END`,
      unknownAttempts: null,
      reason: null,
      lastError: null,
      retryAttempt: null,
      nextRetryAt: null,
      completedAt: null,
      updatedAt: now,
    })
    .where(and(which, inArray(steps.status, STOPPED)))
    .run();
}

/** One reader's steps on these records: finished ones stay as they are. */
function moveSteps(
  tx: Tx,
  to: string,
  archiveIds: string[],
  reader: ArchiveConsumer,
  now: number,
) {
  const { consumerId, kind, datasetId } = reader;
  const planned = {
    configCommit: to,
    ...(reader.kind === "transform"
      ? { publicationGroup: reader.publicationGroup }
      : { assembler: reader.assembler }),
  };
  const ofOtherVersion = and(
    oneOf(steps.archiveId, archiveIds),
    eq(steps.consumerId, consumerId),
    ne(steps.configCommit, to),
  );
  tryAgain(tx, ofOtherVersion, now, planned);
  const isFinished = inArray(steps.status, ["completed", "skipped"]);
  tx.update(steps)
    .set({
      ...planned,
      // What finished it, for an operator who wants it made again.
      madeCommit: sql`CASE WHEN ${isFinished} THEN coalesce(${steps.madeCommit}, ${steps.configCommit}) END`,
    })
    .where(ofOtherVersion)
    .run();
  // A new reader waits if the ZIP was already cleaned up.
  const { transformId, publicationGroup, assembler } = {
    transformId: null,
    publicationGroup: null,
    assembler: null,
    ...reader,
  };
  tx.run(sql`
    INSERT INTO steps (archive_id, config_commit, consumer_id, kind, dataset_id,
      transform_id, publication_group, assembler, status, attempts, updated_at)
    SELECT archive_id, ${to}, ${consumerId}, ${kind}, ${datasetId},
      ${transformId}, ${publicationGroup}, ${assembler},
      CASE WHEN cleanup_phase IS NULL THEN ${reader.status} ELSE 'pending' END, 0, ${now}
    FROM ${records} WHERE ${oneOf(records.archiveId, archiveIds)}
    ON CONFLICT DO NOTHING`);
}

/**
 * Moves the open requests of the version to continue from. Without one, or for
 * other versions, they are of no use: the source lists its rows again.
 */
async function moveRequests(
  move: Move,
  sourceId: string,
  from: string | undefined,
) {
  const { db, to } = move;
  const ofSource = eq(requests.sourceId, sourceId);
  const versions = versionsOf(db, requests, requests.configCommit, ofSource);
  for (const commit of versions.filter((v) => v !== to))
    await inChunks(move, (tx) => {
      const { changes } = tx.run(sql`
        UPDATE OR REPLACE ${requests}
        SET config_commit = ${commit === from ? to : replaced(commit)}
        WHERE rowid IN (SELECT rowid FROM ${requests}
          WHERE ${ofSource} AND ${eq(requests.configCommit, commit)} LIMIT ${move.chunk})`);
      return { done: changes < move.chunk };
    });

  // Another version may have fetched what this one still wanted. A window that
  // is mined again on purpose has a run of its own; a list never repeats a row.
  let last = { runId: "", index: 0 };
  const fetched = (which: SQL | undefined) =>
    db
      .select({ one: sql`1` })
      .from(records)
      .where(
        and(
          eq(records.sourceId, requests.sourceId),
          eq(records.configCommit, to),
          which,
        ),
      );
  await inChunks(move, (tx) => {
    const page = tx
      .select({
        rowid: sql`rowid`.mapWith(Number),
        runId: requests.runId,
        index: requests.recordIndex,
      })
      .from(requests)
      .where(
        and(
          ofSource,
          eq(requests.configCommit, to),
          sql`(run_id, record_index) > (${last.runId}, ${last.index})`,
        ),
      )
      .orderBy(requests.runId, requests.recordIndex)
      .limit(move.chunk)
      .all();
    if (!page.length) return { done: true };
    last = page.at(-1)!;
    tx.delete(requests)
      .where(
        and(
          oneOf(
            sql`rowid`,
            page.map(({ rowid }) => rowid),
          ),
          isNull(requests.archiveId),
          // Apart, so that each is one index lookup and not a scan.
          or(
            exists(
              fetched(
                and(
                  eq(records.recordKey, requests.recordKey),
                  or(
                    eq(records.runId, requests.runId),
                    like(requests.runId, "list-%"),
                  ),
                ),
              ),
            ),
            and(isBulk(requests.runId), exists(fetched(isBulk(records.runId)))),
          ),
        ),
      )
      .run();
    return { done: page.length < move.chunk };
  });
}

async function moveJoin(
  move: Move,
  plan: CountyPlan,
  previous: CountyPlan | undefined,
  datasetId: string,
) {
  const { db, to, now } = move;
  const rows = db
    .select()
    .from(datasets)
    .where(
      and(eq(datasets.datasetId, datasetId), isActive(datasets.configCommit)),
    )
    .all();
  const current = continueFrom(rows, to, previous, (d) => d.updatedAt ?? 0);
  const from = current?.configCommit;
  const meta = datasetsForSource(
    plan,
    plan.datasets[datasetId].sources[0],
  ).find((d) => d.datasetId === datasetId)!;
  const ofDataset = eq(datasets.datasetId, datasetId);
  // First, so a page stored under this version meanwhile has every step.
  db.update(datasets)
    .set({ transforms: meta.transforms })
    .where(and(ofDataset, eq(datasets.configCommit, to)))
    .run();
  await moveRecords(
    move,
    eq(records.datasetId, datasetId),
    from,
    meta.transforms.map((target) =>
      buildConsumer({ kind: "transform", datasetId, ...target }, now),
    ),
  );
  if (!current) return;
  db.transaction(
    (tx) => {
      // Under the same version it may have gone on until now.
      const { status, job } = tx
        .select()
        .from(datasets)
        .where(and(ofDataset, eq(datasets.configCommit, from!)))
        .get()!;
      const reading = job?.phase === "stage" || job?.phase === "assemble";
      const next = {
        sources: meta.sources,
        transforms: meta.transforms,
        assembler: meta.assemble,
        ...(status === "completed" || job?.phase === "commit"
          ? // It only has to store and delete files of the version that joined.
            from !== to && { job: job && { joinedBy: from, ...job } }
          : // Records of older versions may have come in behind its back.
            (from !== to || reading) && startAgain()),
      };
      keepOne(tx, datasets, ofDataset, rows, current, to);
      tx.update(datasets)
        .set(next)
        .where(and(ofDataset, eq(datasets.configCommit, to)))
        .run();
    },
    { behavior: "immediate" },
  );

  /** An unfinished join reads its inputs again: they are all still there. */
  function startAgain() {
    const incomplete = db
      .select()
      .from(sources)
      .where(
        and(
          eq(sources.configCommit, to),
          inArray(sources.sourceId, meta.sources),
        ),
      )
      .all()
      .filter(({ progress }) => progress.relisting)
      .map(({ sourceId }) => sourceId);
    const completedSources = Object.fromEntries(
      Object.entries(current!.completedSources).filter(
        ([id]) => meta.sources.includes(id) && !incomplete.includes(id),
      ),
    );
    const ready = meta.sources.every((id) =>
      Object.hasOwn(completedSources, id),
    );
    return {
      status: ready ? ("ready" as const) : ("waiting" as const),
      completedSources,
      job: null,
      snapshotCounts: null,
      lastError: null,
    };
  }
}

/**
 * Lists the outputs under the new version. The publisher remembers how far it
 * has read a version's list and lets later outputs replace earlier ones, so
 * every output keeps its place. Only lists of several versions are strung
 * together, without the outputs that another list has a newer one for.
 */
async function moveOutputs(
  move: Move,
  group: string,
  previous: CountyPlan | undefined,
) {
  const { db, to } = move;
  const listed = (commit: string) =>
    and(
      eq(publications.publicationGroup, group),
      eq(publications.listedUnder, commit),
    );
  const versions = versionsOf(
    db,
    publications,
    publications.listedUnder,
    eq(publications.publicationGroup, group),
  )
    .filter((v) => v !== to)
    .sort(
      (a, b) =>
        Number(b === previous?.configCommit) -
        Number(a === previous?.configCommit),
    );
  const newer = alias(publications, "newer");
  for (const commit of versions)
    await inChunks(move, (tx) => {
      const page = tx
        .select({
          rowid: sql`${publications}.rowid`.mapWith(Number),
          position: publications.position,
          outdated: sql<number>`${exists(
            tx
              .select({ one: sql`1` })
              .from(newer)
              .where(
                and(
                  eq(newer.slotId, publications.slotId),
                  ne(newer.listedUnder, publications.listedUnder),
                  isActive(newer.listedUnder),
                  sql`(${newer.recordedAt}, ${newer}.rowid) > (${publications.recordedAt}, ${publications}.rowid)`,
                ),
              ),
          )}`,
        })
        .from(publications)
        .where(listed(commit))
        .orderBy(publications.position)
        .limit(move.chunk)
        .all();
      if (!page.length) return { done: true };
      // The list has a gap here if a switch that was cut short took these rows.
      const last = lastIn(to);
      const nextTaken = tx
        .select({ position: min(publications.position) })
        .from(publications)
        .where(and(listed(to), gte(publications.position, page[0].position)))
        .get()!.position;
      const fits = page.filter(
        (o) => last === null || (nextTaken !== null && o.position < nextTaken),
      );
      if (fits.length) place(fits, to, page[0].position);
      const rest = page.slice(fits.length);
      place(
        rest.filter((o) => !o.outdated),
        to,
        (lastIn(to) ?? -1) + 1,
      );
      place(
        rest.filter((o) => o.outdated),
        replaced(commit),
        (lastIn(replaced(commit)) ?? -1) + 1,
      );
      return { done: page.length < move.chunk };

      function lastIn(version: string) {
        return tx
          .select({ last: max(publications.position) })
          .from(publications)
          .where(listed(version))
          .get()!.last;
      }
      function place(outputs: typeof page, version: string, start: number) {
        tx.run(sql`
          UPDATE ${publications} SET listed_under = ${version}, position = ${start} + moved.key
          FROM json_each(${JSON.stringify(outputs.map((o) => o.rowid))}) AS moved
          WHERE ${publications}.rowid = moved.value`);
      }
    });
}

if (!isMainThread && workerData?.switchCounty) {
  const { root, plan, previous, full }: SwitchInput = workerData.switchCounty;
  const db = openCountyDb(root, plan.fips);
  try {
    parentPort!.postMessage(await switchPlan(db, plan, previous, full));
  } finally {
    db.$client.close();
  }
}
