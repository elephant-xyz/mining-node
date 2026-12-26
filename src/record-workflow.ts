import { randomUUID } from "node:crypto";
import { lstat, rm } from "node:fs/promises";
import { join } from "node:path";
import { isDeepStrictEqual } from "node:util";
import * as r from "@restatedev/restate-sdk";
import {
  and,
  countDistinct,
  eq,
  isNull,
  lte,
  max,
  or,
  sql,
  type SQL,
} from "drizzle-orm";
import type { ArtifactStore } from "./artifact-store.ts";
import { cliError, isOcrTransform, shortReport } from "./cli-serve.ts";
import {
  countyDbClient,
  countyMigrated,
  isCurrentVersion,
  syncCountyDb,
  type CountyDb,
} from "./county-db.ts";
import type { CountyJob } from "./county-jobs.ts";
import { pinnedCli, type CountyPlan } from "./county-plan.ts";
import { publications, records, steps } from "./county-schema.ts";
import {
  backoff,
  errText,
  guardedRun,
  isGenuineValidationFailure,
  isOwner,
  MAX_UNKNOWN_TRANSFORM_ATTEMPTS,
  parseTransformValidationFailure,
  runGuarded,
  validateTransformOutcomeReport,
  validateTransformReport,
  validateValidationReport,
  type GuardedOutcome,
  type TransformNonProducingOutcome,
} from "./dataset-dispatch.ts";
import {
  archiveRef,
  deleteInput,
  releaseInput,
  releaseTimes,
  type Tx,
} from "./input-cleanup.ts";
import {
  countyFromPlan,
  fail,
  RETRY_EXHAUSTED_REASON,
  transformConsumerId,
  VALIDATION_FAILED_REASON,
  type StorageArchiveRef,
} from "./input-state.ts";
import {
  publicationHandoffKey,
  publicationSlotKey,
  validateHandoffInput,
} from "./publication-handoff.ts";
import type { ResolveCli } from "./publish-run.ts";
import { dueRedos, openRedo, storeRedo } from "./record-redo.ts";
import type { SharedCounty } from "./source-worker.ts";

const MAX_RUNNING_RECORDS = 8;
/** Keeps one feeder run's journal small. */
const MAX_TURNS = 500;
const POLL_MS = 1000;
const IDLE_MS = 60000;
/**
 * Records of one county in work at once inside a RecordFeeder/drain wave, if
 * the county sets no `recordConcurrency`.
 */
export const DRAIN_CONCURRENCY = 16;
/**
 * Records processed per Restate turn before yielding and self-continuing. Also
 * how many input ZIPs a wave leaves before it deletes them.
 */
export const DRAIN_WAVE_RECORDS = 200;
const MAX_DRAIN_TURNS = 100;

export type FeederInput = {
  c: SharedCounty;
  plan: CountyPlan;
  /** Set by the feeder when it continues a long queue in a new run. */
  resumed?: boolean;
};

type WorkflowInput = FeederInput & {
  /** When the feeder picked the record. Later retries are left alone. */
  now: number;
};

export type TransformLimiter = {
  /** Ending `signal` gives up a place in the queue, not a running `fn`. */
  run: <T>(fn: () => Promise<T>, signal?: AbortSignal) => Promise<T>;
  /** Called within `run`: lets the next one start while `fn` runs. */
  outside: <T>(fn: () => Promise<T>) => Promise<T>;
  setLimit: (next: number | null) => void;
  /** Runs that are active or wait. */
  size: () => number;
};

/**
 * Caps simultaneous record transforms across all counties in this process.
 * A `null` limit runs transforms uncapped; raising or clearing the limit
 * immediately wakes queued waiters in FIFO order.
 */
export function createTransformLimiter(
  initialLimit: number | null,
): TransformLimiter {
  let limit = initialLimit;
  let active = 0;
  const waiters: (() => void)[] = [];
  const drain = () => {
    while (waiters.length > 0 && (limit === null || active < limit)) {
      active++;
      waiters.shift()!();
    }
  };
  return {
    run: async <T>(fn: () => Promise<T>, signal?: AbortSignal): Promise<T> => {
      signal?.throwIfAborted();
      if (waiters.length === 0 && (limit === null || active < limit)) {
        active++;
      } else {
        await new Promise<void>((resolve, reject) => {
          const start = () => {
            signal?.removeEventListener("abort", leave);
            resolve();
          };
          const leave = () => {
            waiters.splice(waiters.indexOf(start), 1);
            reject(signal!.reason);
          };
          waiters.push(start);
          signal?.addEventListener("abort", leave);
        });
      }
      try {
        return await fn();
      } finally {
        active--;
        drain();
      }
    },
    outside: async <T>(fn: () => Promise<T>): Promise<T> => {
      active--;
      drain();
      try {
        return await fn();
      } finally {
        // May exceed the limit until the caller ends, so only light work may
        // follow. Waiting for a place would hold finished uploads back.
        active++;
      }
    },
    setLimit(next: number | null) {
      limit = next;
      drain();
    },
    size: () => active + waiters.length,
  };
}

type Deps = {
  root: string;
  artifacts: ArtifactStore;
  verify: (c: SharedCounty) => Promise<void>;
  resolve: ResolveCli;
  db: (fips: string) => CountyDb;
  job: CountyJob;
  limitTransform?: TransformLimiter["run"];
  limitOcrTransform?: TransformLimiter["run"];
};

type RecordRow = typeof records.$inferSelect;

type PlannedTransform = {
  consumerId: string;
  datasetId: string;
  transformId: string;
  publicationGroup: string;
  /** Set if the step has an output already, which the new one replaces. */
  redoRun?: number;
};

type TransformResult =
  | {
      kind: "completed";
      archive: StorageArchiveRef;
      scriptPath: string;
      scriptSha256: string;
      cliVersion: string;
    }
  | {
      kind: TransformNonProducingOutcome;
      reason: string;
      diagnostics?: string;
    };

/** An old reject can work now, but must not replace a newer answer's output. */
const SUPERSEDED: TransformResult = { kind: "skipped", reason: "SUPERSEDED" };

type StepResult = {
  step: PlannedTransform;
  result: GuardedOutcome<TransformResult>;
};

const plannedTransforms = (plan: CountyPlan): PlannedTransform[] =>
  Object.entries(plan.publications).flatMap(([publicationGroup, ids]) =>
    ids.map((transformId) => {
      const datasetId = plan.transforms[transformId].dataset;
      return {
        consumerId: transformConsumerId(datasetId, transformId),
        datasetId,
        transformId,
        publicationGroup,
      };
    }),
  );

/** Planned transforms that no blocked record is holding up. */
function activeTransforms(db: CountyDb | Tx, plan: CountyPlan) {
  const planned = plannedTransforms(plan);
  if (!planned.length) return planned;
  const blocked = workflowStatements(db).blockedConsumers.all({
    configCommit: plan.configCommit,
    consumers: JSON.stringify(planned.map((p) => p.consumerId)),
  });
  return planned.filter(
    (p) => !blocked.some((b) => b.consumerId === p.consumerId),
  );
}

const queued = [eq(steps.status, "ready"), eq(steps.status, "running")];
const dueRetries = [
  and(eq(steps.status, "failed"), isNull(steps.nextRetryAt)),
  and(
    eq(steps.status, "failed"),
    lte(steps.nextRetryAt, sql.placeholder("now")),
  ),
];
const runnableAtPlaceholder = or(...queued, ...dueRetries);

/**
 * Never tried, or just asked for by an operator. A config change makes old
 * rejects ready again too. The partial index needs this text.
 */
const isNew = sql`${steps.status} = 'ready' AND (${steps.attempts} = 0 OR ${steps.reprocessedAt} = ${steps.updatedAt})`;

const notInTaken = sql`${steps.archiveId} NOT IN (SELECT value FROM json_each(${sql.placeholder("taken")}))`;

function prepareWorkflowStatements(db: CountyDb | Tx) {
  const firstStepQuery = (
    runnable: SQL | undefined,
    rank: SQL | typeof steps.nextRetryAt,
  ) =>
    db
      .select({
        archiveId: records.archiveId,
        runs: records.runs,
        rank: sql<number>`coalesce(${rank}, 0)`.mapWith(Number),
      })
      .from(steps)
      .innerJoin(records, eq(records.archiveId, steps.archiveId))
      .where(
        and(
          eq(steps.configCommit, sql.placeholder("configCommit")),
          eq(steps.consumerId, sql.placeholder("consumerId")),
          runnable,
          notInTaken,
        ),
      )
      .orderBy(rank)
      .limit(1)
      .prepare();

  const publicationInput = sql`${publications.lineage} ->> 'inputArchiveId'`;
  return {
    blockedConsumers: db
      .selectDistinct({ consumerId: steps.consumerId })
      .from(steps)
      .where(
        and(
          eq(steps.configCommit, sql.placeholder("configCommit")),
          sql`${steps.consumerId} IN (SELECT value FROM json_each(${sql.placeholder("consumers")}))`,
          eq(steps.status, "blocked"),
        ),
      )
      .prepare(),
    busyByDataset: db
      .select({
        datasetId: steps.datasetId,
        records: countDistinct(steps.archiveId),
        retrying: sql<number>`max(${steps.status} = 'failed')`,
      })
      .from(steps)
      .where(
        and(
          sql`${steps.archiveId} IN (SELECT value FROM json_each(${sql.placeholder("active")}))`,
          sql`${steps.consumerId} IN (SELECT value FROM json_each(${sql.placeholder("consumers")}))`,
          // The + keeps SQLite off steps_progress, as in updateCatchUp().
          sql`+${steps.configCommit} = ${sql.placeholder("configCommit")}`,
          runnableAtPlaceholder,
        ),
      )
      .groupBy(steps.datasetId)
      .prepare(),
    firstQueue: [isNew, ...queued].map((pred) =>
      firstStepQuery(
        pred,
        pred === isNew ? sql`${steps}.rowid` : steps.nextRetryAt,
      ),
    ),
    firstRetries: dueRetries.map((pred) =>
      firstStepQuery(pred, steps.nextRetryAt),
    ),
    // Deletions that failed or were cut short. The partial index needs this text.
    pendingDeletions: db
      .select({ archiveId: records.archiveId, runs: records.runs })
      .from(records)
      .where(
        and(
          sql`${records.cleanupPhase} = 'deleting'`,
          or(
            isNull(records.cleanupRetryAt),
            lte(records.cleanupRetryAt, sql.placeholder("now")),
          ),
          sql`${records.archiveId} NOT IN (SELECT value FROM json_each(${sql.placeholder("taken")}))`,
        ),
      )
      .limit(sql.placeholder("limit"))
      .prepare(),
    recordByArchiveId: db
      .select()
      .from(records)
      .where(eq(records.archiveId, sql.placeholder("archiveId")))
      .prepare(),
    runnableStepsByRecord: db
      .select({ consumerId: steps.consumerId })
      .from(steps)
      .where(
        and(
          eq(steps.archiveId, sql.placeholder("archiveId")),
          // The + keeps SQLite off steps_progress, as in updateCatchUp().
          sql`+${steps.configCommit} = ${sql.placeholder("configCommit")}`,
          runnableAtPlaceholder,
        ),
      )
      .prepare(),
    completedStepsByRecord: db
      .select({ consumerId: steps.consumerId })
      .from(steps)
      .where(
        and(
          eq(steps.archiveId, sql.placeholder("archiveId")),
          eq(steps.status, "completed"),
        ),
      )
      .prepare(),
    stepByKey: db
      .select()
      .from(steps)
      .where(
        and(
          eq(steps.archiveId, sql.placeholder("archiveId")),
          eq(steps.consumerId, sql.placeholder("consumerId")),
        ),
      )
      .prepare(),
    newerOutput: db
      .select({ one: sql`1` })
      .from(publications)
      .innerJoin(records, eq(records.archiveId, publicationInput))
      .where(
        and(
          eq(publications.slotId, sql.placeholder("slotId")),
          sql`(${records.registeredAt}, ${records.archiveId}) > (${sql.placeholder("registeredAt")}, ${sql.placeholder("archiveId")})`,
        ),
      )
      .prepare(),
    publicationByWorkId: db
      .select()
      .from(publications)
      .where(eq(publications.workId, sql.placeholder("workId")))
      .prepare(),
    maxPublicationPosition: db
      .select({ position: max(publications.position) })
      .from(publications)
      .where(
        and(
          eq(
            publications.publicationGroup,
            sql.placeholder("publicationGroup"),
          ),
          eq(publications.listedUnder, sql.placeholder("listedUnder")),
        ),
      )
      .prepare(),
    setRecordRuns: db
      .update(records)
      .set({ runs: sql.placeholder("runs") })
      .where(eq(records.archiveId, sql.placeholder("archiveId")))
      .prepare(),
  };
}

type WorkflowStatements = ReturnType<typeof prepareWorkflowStatements>;
const workflowStmtCache = new WeakMap<object, WorkflowStatements>();

function workflowStatements(db: CountyDb | Tx): WorkflowStatements {
  const key = countyDbClient(db);
  let stmts = workflowStmtCache.get(key);
  if (!stmts) {
    stmts = prepareWorkflowStatements(db);
    workflowStmtCache.set(key, stmts);
  }
  return stmts;
}

/**
 * The next record for these transforms: new ones first, longest waiting first,
 * then old rejects. Due retries go last, except that one goes first while none
 * is running: it must not wait for a long queue, nor hold up the queue if it
 * keeps failing.
 */
function firstRecord(
  stmts: WorkflowStatements,
  { configCommit }: CountyPlan,
  transforms: PlannedTransform[],
  now: number,
  takenJson: string,
  retrying: boolean,
) {
  // One small query per status and transform, so each is a plain index lookup.
  for (const query of retrying
    ? [...stmts.firstQueue, ...stmts.firstRetries]
    : [...stmts.firstRetries, ...stmts.firstQueue]) {
    let best: { archiveId: string; runs: number; rank: number } | undefined;
    for (const { consumerId } of transforms) {
      const row = query.get({
        configCommit,
        consumerId,
        taken: takenJson,
        now,
      });
      if (row && (!best || row.rank < best.rank)) best = row;
    }
    if (best) return { archiveId: best.archiveId, runs: best.runs };
  }
}

type DrainLane = "all" | "fast" | "ocr";

const stepInLane = (
  step: Pick<PlannedTransform, "transformId" | "publicationGroup">,
  lane: DrainLane,
) =>
  lane === "all" ||
  isOcrTransform(step.transformId, step.publicationGroup) === (lane === "ocr");

/**
 * Records of this version with something to do, leaving out `running` and
 * `killed`. Each free place goes to the dataset with the fewest records running,
 * so that a long queue in one dataset never holds up another.
 */
export function nextRecords(
  db: CountyDb,
  plan: CountyPlan,
  now: number,
  limit: number,
  running: string[] = [],
  killed: string[] = [],
  lane: DrainLane = "all",
) {
  const stmts = workflowStatements(db);
  const found = new Map<string, { archiveId: string; runs: number }>();
  const taken = () => [...running, ...killed, ...found.keys()];
  const active = activeTransforms(db, plan).filter((t) => stepInLane(t, lane));
  const consumerIds = active.map((t) => t.consumerId);
  const consumersJson = JSON.stringify(consumerIds);
  const waiting = Map.groupBy(active, (t) => t.datasetId);
  while (found.size < limit && waiting.size) {
    const activeIds = [...running, ...found.keys()];
    const busyRows = activeIds.length
      ? stmts.busyByDataset.all({
          active: JSON.stringify(activeIds),
          consumers: consumersJson,
          configCommit: plan.configCommit,
          now,
        })
      : [];
    const busy = new Map(busyRows.map((row) => [row.datasetId, row]));
    // ponytail: a tie goes to the first in the manifest. With more datasets
    // than MAX_RUNNING_RECORDS (counties have 4 at most) the last could starve.
    const [datasetId] = [...waiting.keys()].sort(
      (a, b) => (busy.get(a)?.records ?? 0) - (busy.get(b)?.records ?? 0),
    );
    const next = firstRecord(
      stmts,
      plan,
      waiting.get(datasetId)!,
      now,
      JSON.stringify(taken()),
      !!busy.get(datasetId)?.retrying,
    );
    if (next) found.set(next.archiveId, next);
    else waiting.delete(datasetId);
  }
  if (lane !== "ocr" && found.size < limit) {
    const deletions = stmts.pendingDeletions.all({
      now,
      taken: JSON.stringify(taken()),
      limit: limit - found.size,
    });
    for (const row of deletions) found.set(row.archiveId, row);
  }
  // Last, so that a redo never holds up a record that has no output yet.
  if (found.size < limit)
    for (const redo of dueRedos(db, plan, active, now, {
      limit: limit - found.size,
      running: taken(),
    }))
      if (found.size < limit) found.set(redo.archiveId, redo);
  return [...found.values()];
}

/** The record and its transforms to run now, in plan order. */
function readJob(
  db: CountyDb,
  plan: CountyPlan,
  archiveId: string,
  run: number,
  now: number,
) {
  const stmts = workflowStatements(db);
  const record = stmts.recordByArchiveId.get({ archiveId });
  if (!record || record.runs !== run) return null;
  const active = activeTransforms(db, plan);
  const runnable = new Set(
    stmts.runnableStepsByRecord
      .all({ archiveId, configCommit: plan.configCommit, now })
      .concat(dueRedos(db, plan, active, now, { archiveId }))
      .map((s) => s.consumerId),
  );
  const completed = stmts.completedStepsByRecord
    .all({ archiveId })
    .map((s) => s.consumerId);
  const todo = active
    .filter((p) => runnable.has(p.consumerId))
    .map((p) =>
      completed.includes(p.consumerId) ? { ...p, redoRun: run } : p,
    );
  return { record, todo };
}

/**
 * The next records with the transforms to run now, see nextRecords(). Null if
 * the county has moved on to another configuration.
 */
export function pickRecords(
  db: CountyDb,
  plan: CountyPlan,
  now: number,
  ...rest: [
    limit: number,
    running: string[],
    exclude: string[],
    lane: DrainLane,
  ]
) {
  if (!isCurrentVersion(db, plan.configCommit)) return null;
  return nextRecords(db, plan, now, ...rest).flatMap(
    ({ archiveId, runs }) => readJob(db, plan, archiveId, runs, now) ?? [],
  );
}

const activeTransformAttempts = new Set<string>();

/** Whether this process currently owns an in-flight transform attempt directory. */
export const isTransformAttemptActive = (attemptName: string) =>
  activeTransformAttempts.has(attemptName);

const validationFailureDiagnostics = (v: {
  error_count: number;
  data_groups: number;
}) =>
  `validate failed: valid=false error_count=${v.error_count} data_groups=${v.data_groups}`;

async function assertNoOutputZip(outputZip: string, message: string) {
  const written = await lstat(outputZip).catch((e: NodeJS.ErrnoException) => {
    if (e.code !== "ENOENT") throw e;
  });
  if (written) throw Error(message);
}

/** Whether this elephant-cli version supports combined `transform --validate`. */
function supportsTransformValidate(version: string): boolean {
  const match = /^v?(\d+)\.(\d+)\.(\d+)$/.exec(version.replace(/-local$/, ""));
  if (!match) return false;
  const major = Number(match[1]);
  const minor = Number(match[2]);
  return major > 2 || (major === 2 && minor >= 18);
}

/** Runs the pinned transform, validates its output and stores the ZIP. */
async function transformRecord(
  deps: Deps,
  { c, plan }: FeederInput,
  record: RecordRow,
  step: PlannedTransform,
  checkOwner: () => Promise<void>,
): Promise<TransformResult> {
  const { archiveId } = record;
  const { datasetId, transformId, publicationGroup, redoRun } = step;
  const attemptName = archiveId + "-" + randomUUID();
  const workDir = join(
    deps.root,
    "transform-work",
    plan.fips,
    plan.configCommit,
    datasetId,
    transformId,
    attemptName,
  );
  activeTransformAttempts.add(attemptName);
  try {
    const inputZip = join(workDir, "input.zip");
    const outputZip = join(workDir, "output.zip");

    await deps.artifacts.materialize(archiveRef(record), inputZip, {
      link: true,
    });

    const { cli, version } = await deps.resolve();
    const combined = supportsTransformValidate(version);
    const pinned = pinnedCli(cli, plan.configCommit);
    const timeoutMs = c.publish?.timeoutMs ?? 300000;
    const ocr = isOcrTransform(transformId, publicationGroup);
    const transformLimit = ocr ? deps.limitOcrTransform : deps.limitTransform;
    const callTransform = <T>(fn: () => Promise<T>) =>
      transformLimit ? transformLimit(fn) : fn();
    const callValidate = <T>(fn: () => Promise<T>) =>
      deps.limitTransform ? deps.limitTransform(fn) : fn();

    const t = await callTransform(() =>
      pinned(
        [
          "transform",
          "--state",
          plan.state,
          "--county",
          plan.scriptCounty,
          "--transform",
          transformId,
          "--input-zip",
          inputZip,
          "--output-zip",
          outputZip,
          "--embed-captures",
          ...(combined ? ["--validate"] : []),
        ],
        timeoutMs,
        // Keep every classified OCR transform (including group-only matches)
        // out of the shared compute serve worker.
        ocr ? { ELEPHANT_CLI_SERVE: "0" } : undefined,
      ),
    );
    if (!t.ok) {
      const classified = validateTransformOutcomeReport(
        t.report,
        plan,
        datasetId,
        transformId,
        publicationGroup,
        inputZip,
      );
      if (classified) {
        await assertNoOutputZip(
          outputZip,
          "transform wrote output zip alongside non-producing outcome",
        );
        return { kind: classified.outcome, reason: classified.reason };
      }
      if (combined) {
        const failed = parseTransformValidationFailure(
          t.report,
          plan,
          datasetId,
          transformId,
          publicationGroup,
          inputZip,
        );
        if (failed) {
          await assertNoOutputZip(
            outputZip,
            "transform wrote output zip alongside validation failure",
          );
          return {
            kind: "rejected",
            reason: VALIDATION_FAILED_REASON,
            diagnostics: validationFailureDiagnostics(failed),
          };
        }
      }
      throw cliError("transform failed: " + shortReport(t.report), t.report);
    }
    const { scriptPath, scriptSha256 } = validateTransformReport(
      t.report,
      plan,
      datasetId,
      transformId,
      publicationGroup,
      { inputZip, outputZip, validate: combined },
    );
    const st = await lstat(outputZip).catch(() => null);
    if (!st?.isFile() || st.size <= 0)
      throw Error("transform produced missing or empty output zip");

    if (!combined) {
      const validateCsv = join(workDir, "validate.csv");
      const v = await callValidate(() =>
        pinned(["validate", outputZip, "--output-csv", validateCsv], timeoutMs),
      );
      if (!v.ok) {
        if (isGenuineValidationFailure(v.report, outputZip)) {
          return {
            kind: "rejected",
            reason: VALIDATION_FAILED_REASON,
            diagnostics: validationFailureDiagnostics(v.report),
          };
        }
        throw cliError("validate failed: " + shortReport(v.report), v.report);
      }
      validateValidationReport(v.report, outputZip);
    }

    if (
      redoRun === undefined &&
      (await deps.job("hasNewerOutput", plan.fips, plan.fips, record, step))
    )
      return SUPERSEDED;
    await checkOwner();
    // ponytail: transformArtifactKey is deterministic without runId,
    // relying on deterministic CLI ZIP output across crash-replay retries.
    const committed = await deps.artifacts.putTransformOutput(
      {
        fips: plan.fips,
        configCommit: plan.configCommit,
        datasetId,
        transformId,
        publicationGroup,
        inputArchiveId: archiveId,
        redoRun,
      },
      outputZip,
      { consume: true, label: "transform output ZIP" },
    );
    return {
      kind: "completed",
      archive: committed.archive,
      scriptPath,
      scriptSha256,
      cliVersion: version,
    };
  } finally {
    await rm(workDir, { recursive: true, force: true }).catch(() => {});
    activeTransformAttempts.delete(attemptName);
  }
}

/** Whether a later download of the same row already gave this output. */
export function hasNewerOutput(
  tx: CountyDb | Tx,
  fips: string,
  { recordKey, registeredAt, archiveId }: RecordRow,
  { publicationGroup, datasetId, transformId }: PlannedTransform,
) {
  const slotId = publicationSlotKey({
    fips,
    publicationGroup,
    datasetId,
    transformId,
    recordKey,
  });
  return !!workflowStatements(tx).newerOutput.get({
    slotId,
    registeredAt,
    archiveId,
  });
}

/** Adds a validated output at the end of its group's list. */
function storeOutput(
  tx: Tx,
  { c, plan }: FeederInput,
  record: RecordRow,
  { datasetId, transformId, publicationGroup, redoRun }: PlannedTransform,
  result: Extract<TransformResult, { kind: "completed" }>,
  now: number,
) {
  const { archive, scriptPath, scriptSha256, cliVersion } = result;
  const assembler = plan.datasets[datasetId]?.assemble;
  const lineage = {
    inputArchiveId: record.archiveId,
    inputKind: record.kind,
    ...(record.sourceId ? { sourceId: record.sourceId } : {}),
    ...(assembler ? { assembler } : {}),
    runId: record.runId,
    recordKey: record.recordKey,
    ...(record.recordIndex !== null ? { recordIndex: record.recordIndex } : {}),
    inputSha256: record.sha256,
    ...(redoRun === undefined ? {} : { redoRun }),
  };
  const producer = { datasetId, transformId, scriptPath, scriptSha256 };
  const { configCommit } = plan;
  const { workId, slotId } = validateHandoffInput(
    publicationHandoffKey(plan.fips, publicationGroup),
    {
      county: countyFromPlan(plan),
      publicationGroup,
      configCommit,
      archive,
      producer,
      lineage,
      cliVersion,
    },
  );
  const output = {
    workId,
    slotId,
    publicationGroup,
    configCommit,
    ...producer,
    location: archive.location,
    sha256: archive.sha256,
    bytes: archive.bytes,
    lineage,
    owner: c.owner,
    generation: c.generation,
    cliVersion,
  };
  const stmts = workflowStatements(tx);
  const existing = stmts.publicationByWorkId.get({ workId });
  if (existing) {
    const {
      position: _position,
      recordedAt: _recordedAt,
      listedUnder: _listedUnder,
      ...prior
    } = existing;
    if (!isDeepStrictEqual(prior, output))
      fail("Conflicting transform output for " + workId);
    return;
  }
  const last = stmts.maxPublicationPosition.get({
    publicationGroup,
    listedUnder: configCommit,
  })?.position;
  tx.insert(publications)
    .values({
      ...output,
      listedUnder: configCommit,
      position: (last ?? -1) + 1,
      recordedAt: now,
    })
    .run();
}

/** What a step's row becomes after an attempt. */
function stepAfter(
  step: Pick<
    typeof steps.$inferSelect,
    "attempts" | "retryAttempt" | "unknownAttempts"
  >,
  result: Exclude<GuardedOutcome<TransformResult>, { outcome: "aborted" }>,
  retryMs: number,
  now: number,
): Partial<typeof steps.$inferInsert> {
  const base = {
    attempts: step.attempts + 1,
    reason: null,
    lastError: null,
    retryAttempt: null,
    nextRetryAt: null,
    updatedAt: now,
  };
  const retry = (lastError: string) => {
    const retryAttempt = (step.retryAttempt ?? 0) + 1;
    return {
      ...base,
      status: "failed" as const,
      lastError,
      retryAttempt,
      nextRetryAt: now + backoff(retryMs, retryAttempt),
    };
  };
  if (result.outcome === "failed") {
    if (result.transient) return retry(result.error);
    const unknownAttempts = (step.unknownAttempts ?? 0) + 1;
    if (unknownAttempts < MAX_UNKNOWN_TRANSFORM_ATTEMPTS)
      return { ...retry(result.error), unknownAttempts };
    return {
      ...base,
      status: "rejected",
      reason: RETRY_EXHAUSTED_REASON,
      lastError: result.error,
      unknownAttempts,
    };
  }
  const { value } = result;
  switch (value.kind) {
    case "completed":
      return { ...base, status: "completed", completedAt: now };
    case "skipped":
      return {
        ...base,
        status: "skipped",
        reason: value.reason,
        completedAt: now,
      };
    case "retryable":
      return { ...retry("retryable: " + value.reason), reason: value.reason };
    default:
      return {
        ...base,
        status: value.kind,
        reason: value.reason,
        lastError: value.diagnostics ?? null,
      };
  }
}

/**
 * Writes a finished run in one transaction. Repeating it changes nothing.
 * Returns whether the input ZIP can go.
 */
export function storeResults(
  db: CountyDb,
  input: FeederInput,
  archiveId: string,
  run: number,
  results: StepResult[],
  now: number,
): boolean {
  const stmts = workflowStatements(db);
  return db.transaction(
    (tx) => {
      const record = stmts.recordByArchiveId.get({ archiveId })!;
      if (record.runs !== run) return record.cleanupPhase === "deleting";
      const active = activeTransforms(tx, input.plan);
      for (const { step: planned, result: attempt } of results) {
        let result = attempt;
        if (result.outcome === "aborted") continue;
        const at = and(
          eq(steps.archiveId, archiveId),
          eq(steps.consumerId, planned.consumerId),
        );
        const step = stmts.stepByKey.get({
          archiveId,
          consumerId: planned.consumerId,
        })!;
        // The configuration changed during the run: the new one does this step.
        if (
          step.configCommit !== input.plan.configCommit ||
          !isCurrentVersion(tx, input.plan.configCommit)
        )
          continue;
        // A finished step only runs for a redo, which may have been stopped.
        const isRedo = step.status === "completed" || step.status === "skipped";
        const redo = isRedo && openRedo(tx, archiveId, planned.consumerId);
        if (isRedo && !redo) continue;
        if (result.outcome === "ok") {
          // One record is enough to pause a transform. The others that ran at
          // the same time stay as they were and run again after the pause.
          if (
            result.value.kind === "blocked" &&
            !active.some((a) => a.consumerId === planned.consumerId)
          )
            continue;
          // Again, as the newer one can have finished meanwhile.
          if (
            !redo &&
            result.value.kind === "completed" &&
            hasNewerOutput(tx, input.plan.fips, record, planned)
          )
            result = { outcome: "ok", value: SUPERSEDED };
          if (result.value.kind === "completed")
            try {
              storeOutput(tx, input, record, planned, result.value, now);
            } catch (e) {
              // A conflicting output fails its own transform, not its siblings.
              if (!(e instanceof r.TerminalError)) throw e;
              result = { outcome: "failed", error: errText(e) };
            }
        }
        const after = stepAfter(redo || step, result, input.c.retryMs, now);
        if (redo) storeRedo(tx, redo, after);
        else tx.update(steps).set(after).where(at).run();
      }
      stmts.setRecordRuns.run({ runs: run + 1, archiveId });
      return releaseInput(tx, archiveId, now);
    },
    { behavior: "immediate" },
  );
}

export function recordWorkflow(deps: Deps) {
  return r.workflow({
    name: "RecordWorkflow",
    options: {
      ingressPrivate: true,
      inactivityTimeout: { minutes: 30 },
      abortTimeout: { hours: 2 },
      // Every run has its own key and is never asked for again, so a day's
      // worth of them (the default) would only fill the disk.
      workflowRetention: { hours: 1 },
      journalRetention: { hours: 1 },
    },
    handlers: {
      run: async (
        ctx: r.WorkflowContext,
        input: WorkflowInput,
      ): Promise<{ owned: boolean }> => {
        const { c, plan } = input;
        const verify = () => deps.verify(c);
        const [archiveId, runText] = ctx.key.split("~");
        const run = Number(runText);
        const db = deps.db(plan.fips);
        const job = await ctx.run("read-record", async () =>
          readJob(db, plan, archiveId, run, input.now),
        );
        if (!job) return { owned: true };
        const { record, todo } = job;
        const outcomes = await r.RestatePromise.all(
          todo.map((step) =>
            guardedRun(ctx, "transform:" + step.transformId, verify, (check) =>
              transformRecord(deps, input, record, step, check),
            ),
          ),
        );
        const now = await ctx.date.now();
        const results = todo.map((step, i) => ({ step, result: outcomes[i] }));
        const { owned, released } = await ctx.run("store-results", async () => {
          const owned = await verify().then(
            () => true,
            () => false,
          );
          // Without ownership only the run is counted, so the next one gets a
          // new workflow key.
          const kept = owned ? results : [];
          return {
            owned,
            released: storeResults(db, input, archiveId, run, kept, now),
          };
        });
        if (owned && released)
          await ctx.run("delete-input", async () => {
            const at = releaseTimes(db, [archiveId]).get(archiveId);
            await syncCountyDb(db);
            return deleteInput(
              { db, fips: plan.fips, artifacts: deps.artifacts, verify },
              archiveId,
              at,
              c.retryMs,
              now,
            );
          });
        return { owned };
      },
    },
  });
}

/**
 * Processes up to `atLeast` ready records, or more if the county has many in
 * work at once, in-process using a bounded
 * concurrency pool, avoiding per-record Restate workflow overhead.
 * Crash recovery relies on SQLite (`records.runs`, `steps`, `publications`)
 * and idempotent `putTransformOutput` / `deleteInput`. Input ZIPs go in batches
 * and at the end of the wave, so that one database sync covers many of them.
 */
async function drainWave(
  deps: Deps,
  db: CountyDb,
  input: FeederInput,
  now: number,
  atLeast: number,
  signal?: AbortSignal,
) {
  const { c, plan } = input;
  const inWork = c.recordConcurrency ?? DRAIN_CONCURRENCY;
  // While the last records of a wave finish, their places stay empty.
  const maxRecords = Math.max(atLeast, 12 * (c.recordConcurrency ?? 0));
  const verify = () => deps.verify(c);
  const began = Date.now();
  const stamp = () => now + (Date.now() - began);
  const inFlight = new Map<string, Promise<void>>();
  const planned = plannedTransforms(plan);
  const hasMixedTransforms =
    planned.some((t) => isOcrTransform(t.transformId, t.publicationGroup)) &&
    planned.some((t) => !isOcrTransform(t.transformId, t.publicationGroup));
  const laneCount: Record<DrainLane, number> = { all: 0, fast: 0, ocr: 0 };
  const laneStarted: Record<DrainLane, number> = { all: 0, fast: 0, ocr: 0 };
  const released: string[] = [];
  let deletingIds: string[] = [];
  let deleting: Promise<void> | undefined;
  let deleteErr: unknown;
  let hasDeleteErr = false;
  let stop = false;
  let finished = false;

  const processRecord = async (
    job: NonNullable<ReturnType<typeof readJob>>,
    lane: DrainLane,
  ) => {
    const { record } = job;
    const { archiveId, runs: run } = record;
    const todo = job.todo.filter((step) => stepInLane(step, lane));
    const outcomes = await Promise.all(
      todo.map((step) =>
        runGuarded(verify, (check) =>
          transformRecord(deps, input, record, step, check),
        ),
      ),
    );
    const results = todo.map((step, i) => ({ step, result: outcomes[i] }));
    const stillOwned = await verify().then(
      () => true,
      () => false,
    );
    const canDelete = await deps.job(
      "storeResults",
      plan.fips,
      input,
      archiveId,
      run,
      stillOwned ? results : [],
      stamp(),
    );
    if (stillOwned && canDelete) released.push(archiveId);
    if (!stillOwned) stop = true;
  };

  const startDeleteBatch = () => {
    if (deleting || !released.length) return;
    const batch = released.splice(0);
    deletingIds = batch;
    deleting = (async () => {
      try {
        const releases = releaseTimes(db, batch);
        await syncCountyDb(db);
        const cleanup = {
          db,
          fips: plan.fips,
          artifacts: deps.artifacts,
          verify,
        };
        const queue = batch.values();
        const deleteQueued = async () => {
          for (const archiveId of queue)
            await deleteInput(
              cleanup,
              archiveId,
              releases.get(archiveId),
              c.retryMs,
              stamp(),
            );
        };
        // Not Promise.all: a retry must not start while deletions still run.
        const done = await Promise.allSettled(
          Array.from({ length: DRAIN_CONCURRENCY }, deleteQueued),
        );
        const failed = done.find((d) => d.status === "rejected");
        if (failed) throw failed.reason;
      } catch (err) {
        deleteErr = err;
        hasDeleteErr = true;
        stop = true;
      } finally {
        deletingIds = [];
        deleting = undefined;
      }
    })();
  };

  const deleteReleased = async () => {
    await deleting;
    if (hasDeleteErr) throw deleteErr;
    startDeleteBatch();
    await deleting;
    if (hasDeleteErr) throw deleteErr;
  };

  const lanes: readonly DrainLane[] = hasMixedTransforms
    ? ["fast", "ocr"]
    : ["all"];

  const laneWant = (lane: DrainLane) => {
    // While OCR is holding this wave open, let fast work continue draining
    // (flushing released input deletions in bounded batches so fast-only
    // datasets never stall behind OCR either).
    const budget =
      lane === "fast" && laneCount.ocr > 0 && released.length < maxRecords
        ? inWork
        : maxRecords - laneStarted[lane];
    // Few OCR transforms run at once, so more records would only wait there.
    const places =
      lane === "ocr" ? Math.min(inWork, DRAIN_CONCURRENCY) : inWork;
    return Math.min(places - laneCount[lane], budget);
  };

  const fillLane = async (lane: DrainLane) => {
    const want = laneWant(lane);
    if (stop || signal?.aborted || want <= 0) return;
    const excludeReleased = deletingIds.length
      ? [...released, ...deletingIds]
      : released;
    const picked = await deps.job(
      "pickRecords",
      plan.fips,
      plan,
      stamp(),
      want,
      [...inFlight.keys()],
      excludeReleased,
      lane,
    );
    if (!picked) stop = true;
    if (!picked || stop || signal?.aborted) return;
    for (const job of picked) {
      const { archiveId } = job.record;
      // Let the fast lane commit non-OCR steps first so slow OCR never holds
      // up fast outputs on the same record.
      if (lane === "ocr" && job.todo.some((s) => stepInLane(s, "fast")))
        continue;
      laneStarted[lane]++;
      laneCount[lane]++;
      // A failed one ends the wave and stays, so that the wave throws its error.
      const task = processRecord(job, lane).then(() => {
        finished = true;
        laneCount[lane]--;
        inFlight.delete(archiveId);
      });
      task.catch(() => (stop = true));
      inFlight.set(archiveId, task);
    }
  };

  const fill = async () => {
    // Again for the places that became free while it was picking.
    do {
      finished = false;
      if (released.length >= Math.min(maxRecords, DRAIN_WAVE_RECORDS))
        startDeleteBatch();
      for (const lane of lanes) await fillLane(lane);
    } while (finished);
  };

  try {
    await fill();
    while (inFlight.size) {
      const waits: Promise<void>[] = [...inFlight.values()];
      if (deleting) waits.push(deleting);
      if (!stop && !signal?.aborted && lanes.some((l) => laneWant(l) > 0)) {
        let timer: ReturnType<typeof setTimeout> | undefined;
        const poll = new Promise<void>((resolve) => {
          timer = setTimeout(resolve, POLL_MS);
        });
        try {
          await Promise.race([...waits, poll]);
        } finally {
          clearTimeout(timer);
        }
      } else {
        await Promise.race(waits);
      }
      await fill();
    }
  } finally {
    await Promise.allSettled(inFlight.values());
    await deleteReleased();
  }
  const processed = hasMixedTransforms
    ? Math.min(maxRecords, Math.max(laneStarted.fast, laneStarted.ocr))
    : laneStarted.all;
  return { processed, stop };
}

/** Shared feeder preamble; preserves exact journal order for `run` and `drain`. */
async function feederStart(
  ctx: r.ObjectContext,
  deps: Deps,
  input: FeederInput,
) {
  if (ctx.key !== input.plan.fips)
    throw new r.TerminalError(
      `RecordFeeder key mismatch: expected ${input.plan.fips}, got ${ctx.key}`,
    );
  // A continuation takes over the newest input, which can be for a
  // newer config version than the queue it started with.
  if (!input.resumed) ctx.set("newest", input);
  const { c, plan } = (await ctx.get<FeederInput>("newest")) ?? input;
  const start = await ctx.date.now();
  // A long queue is worked off in several runs. Runs that others sent
  // in the meantime leave it to the one that continues.
  const resumeSent = await ctx.get<number>("resumeSent");
  if (!input.resumed && start - (resumeSent ?? 0) < IDLE_MS) return null;
  ctx.clear("resumeSent");
  const migrated = await ctx.run("is-migrated", async () =>
    countyMigrated(deps.root, plan.fips),
  );
  if (!migrated || !(await isOwner(ctx, () => deps.verify(c)))) return null;
  // The last run already watched for new work until `idleUntil`, so runs
  // queued behind it look once and end.
  let idleUntil = (await ctx.get<number>("idleUntil")) ?? 0;
  if (start - idleUntil > IDLE_MS) idleUntil = start + IDLE_MS;
  return { c, plan, db: deps.db(plan.fips), idleUntil };
}

export function recordFeeder(
  deps: Deps & { workflow: ReturnType<typeof recordWorkflow> },
) {
  const self: r.VirtualObjectDefinition<
    "RecordFeeder",
    {
      run: (ctx: r.ObjectContext, input: FeederInput) => Promise<void>;
      drain: (ctx: r.ObjectContext, input: FeederInput) => Promise<void>;
    }
  > = r.object({
    name: "RecordFeeder",
    handlers: {
      run: r.handlers.object.exclusive(
        { ingressPrivate: true },
        async (ctx: r.ObjectContext, input: FeederInput): Promise<void> => {
          const started = await feederStart(ctx, deps, input);
          if (!started) return;
          const { c, plan, db } = started;
          let { idleUntil } = started;
          type Finished = {
            archiveId: string;
            runs: number;
            /** Missing if the workflow was killed. */
            result?: { owned: boolean };
          };
          const running = new Map<string, r.RestatePromise<Finished>>();
          const killed: string[] = [];
          let owned = true;
          let turn = 0;
          for (; owned && turn < MAX_TURNS; turn++) {
            const now = await ctx.date.now();
            const next = await ctx.run("next-records", async () =>
              isCurrentVersion(db, plan.configCommit)
                ? nextRecords(
                    db,
                    plan,
                    now,
                    MAX_RUNNING_RECORDS - running.size,
                    [...running.keys()],
                    killed,
                  )
                : null,
            );
            // The configuration changed: a run with the new plan goes on.
            if (!next) break;
            for (const { archiveId, runs } of next)
              running.set(
                archiveId,
                ctx
                  .workflowClient(deps.workflow, `${archiveId}~${runs}`)
                  .run({ c, plan, now })
                  .map((result) => ({ archiveId, runs, result })),
              );
            if (running.size) idleUntil = now + IDLE_MS;
            else if (now >= idleUntil) break;
            const waits: r.RestatePromise<Finished | null>[] = [
              ...running.values(),
            ];
            if (running.size < MAX_RUNNING_RECORDS)
              waits.push(ctx.sleep(POLL_MS).map(() => null));
            const finished = await r.RestatePromise.race(waits);
            if (!finished) continue;
            const { archiveId, runs, result } = finished;
            if (result) {
              running.delete(archiveId);
              owned = result.owned;
            } else {
              // Give the record a new workflow key for the next feeder run.
              await ctx.run("skip-killed", async () => {
                db.update(records)
                  .set({ runs: runs + 1 })
                  .where(
                    and(
                      eq(records.archiveId, archiveId),
                      eq(records.runs, runs),
                    ),
                  )
                  .run();
              });
              running.delete(archiveId);
              killed.push(archiveId);
            }
          }
          await r.RestatePromise.all([...running.values()]);
          ctx.set("idleUntil", idleUntil);
          if (turn < MAX_TURNS || !owned) return;
          ctx.set("resumeSent", await ctx.date.now());
          ctx.objectSendClient(self, ctx.key).drain({ c, plan, resumed: true });
        },
      ),
      drain: r.handlers.object.exclusive(
        {
          ingressPrivate: true,
          idempotencyRetention: { minutes: 5 },
          inactivityTimeout: { minutes: 30 },
          abortTimeout: { hours: 2 },
        },
        async (ctx: r.ObjectContext, input: FeederInput): Promise<void> => {
          const started = await feederStart(ctx, deps, input);
          if (!started) return;
          const { c, plan, db } = started;
          let { idleUntil } = started;
          let totalProcessed = 0;
          let stop = false;
          let turn = 0;
          const signal = ctx.request().attemptCompletedSignal;
          for (; turn < MAX_DRAIN_TURNS; turn++) {
            const now = await ctx.date.now();
            const wave = await ctx.run("drain-wave", () =>
              drainWave(
                deps,
                db,
                { c, plan },
                now,
                DRAIN_WAVE_RECORDS - totalProcessed,
                signal,
              ),
            );
            totalProcessed += wave.processed;
            stop = wave.stop;
            if (wave.processed > 0) idleUntil = now + IDLE_MS;
            if (
              stop ||
              totalProcessed >= DRAIN_WAVE_RECORDS ||
              now >= idleUntil
            )
              break;
            await ctx.sleep(POLL_MS);
          }
          ctx.set("idleUntil", idleUntil);
          if (
            stop ||
            (totalProcessed < DRAIN_WAVE_RECORDS && turn < MAX_DRAIN_TURNS)
          )
            return;
          ctx.set("resumeSent", await ctx.date.now());
          ctx.objectSendClient(self, ctx.key).drain({ c, plan, resumed: true });
        },
      ),
    },
  });
  return self;
}
