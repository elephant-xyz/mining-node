import { appendFile, lstat, mkdir, readdir, rm, rmdir } from "node:fs/promises";
import { join, resolve, sep } from "node:path";
import * as r from "@restatedev/restate-sdk";
import {
  inspectArtifactFile,
  type ArtifactIntegrity,
  type ArtifactStore,
} from "./artifact-store.ts";
import { resolveSourceConfig, type SharedInputCountyConfig } from "./config.ts";
import {
  fetchedRows,
  listRows,
  localCdpUrl,
  prepareRun,
  readList,
  recordStem,
  type PrepareRun,
  type PrepareSession,
  type Progress,
} from "./cli-prepare.ts";
import {
  FULL_COMMIT_SHA,
  pinnedCli,
  type CountyPlan,
  type SourceAcquisitionSink,
  type SourceMode,
} from "./county-plan.ts";
import {
  countyFromPlan,
  datasetsForSource,
  datasetTracker,
  datasetTrackerKey,
  inputArchive,
  sourceArchiveKey,
  sourceArtifactKey,
  sourceConsumersFromPlan,
  sourceRecordKey,
  type StorageArchiveRef,
} from "./input-state.ts";
import type {
  AssemblyRunInput,
  TransformWakeInput,
} from "./dataset-dispatch.ts";
import { paced } from "./mining-worker.ts";
import { lock, readJson, writeJson } from "./mortgage-publish.ts";
import type { PacingTarget } from "./pacer.ts";
import type { ResolveCli } from "./publish-run.ts";
import type { Gate } from "./runner.ts";
import { day, schedule, type Window } from "./schedule.ts";

export type SharedCounty = SharedInputCountyConfig & { county: string };

export type SourceWorkerStatus = {
  sourceId?: string;
  mode?: SourceMode;
  configCommit?: string;
  cursor?: string;
  recent?: Window & { through: string };
  lastRecent?: string;
  blockedUntil?: number;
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

type StagedRecord = {
  runId: string;
  recordIndex: number;
  row: string;
  archivePath: string;
  expected?: ArtifactIntegrity;
  archive?: StorageArchiveRef;
};
type CommittedRecord = StagedRecord & { archive: StorageArchiveRef };
type BatchOutcome = Pick<PrepareRun, "more" | "retryOnly" | "stopped">;
type Retry = { date: string; run: string; due: number; attempt: number };
type SourceProgress = SourceWorkerStatus & {
  pass?: string;
  retries?: Retry[];
  retried?: boolean;
  list?: string;
  listDone?: boolean;
  bulkDone?: boolean;
};

const SAFE_RUN_ID_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/;
const RECORD_JSON_RE = /^\d{4,}\.json$/;
const KNOWN_RUN_FILES = new Set([
  "params.json",
  "rows.jsonl",
  "progress.json",
  "run.json",
]);
const KNOWN_RUN_ENTRIES = new Set([...KNOWN_RUN_FILES, "records", "prepared"]);

function assertSafeRunIdentity(runId: string, recordIndex: number) {
  if (
    !SAFE_RUN_ID_RE.test(runId) ||
    !Number.isInteger(recordIndex) ||
    recordIndex < 1
  )
    throw Error(`Unsafe staging identity for ${runId}#${String(recordIndex)}`);
}

async function safeStagingPath(
  workRoot: string,
  segments: readonly string[],
  expect?: "dir" | "file",
): Promise<string> {
  const resolvedRoot = resolve(workRoot);
  const rootPrefix = resolvedRoot.endsWith(sep)
    ? resolvedRoot
    : resolvedRoot + sep;
  let current = workRoot;
  let checkExists = true;
  for (let i = 0; i < segments.length; i++) {
    const seg = segments[i];
    if (
      !seg ||
      seg === "." ||
      seg === ".." ||
      seg.includes("/") ||
      seg.includes("\\") ||
      seg.includes("\0")
    )
      throw Error(`Unsafe staging path segment: ${seg}`);
    current = join(current, seg);
    if (!resolve(current).startsWith(rootPrefix))
      throw Error(`Staging path escapes work root: ${segments.join("/")}`);
    if (!checkExists) continue;
    let st;
    try {
      st = await lstat(current);
    } catch (e) {
      if ((e as NodeJS.ErrnoException).code === "ENOENT") {
        checkExists = false;
        continue;
      }
      throw e;
    }
    if (st.isSymbolicLink())
      throw Error(
        `Unsafe staging path crosses symlink: ${segments.slice(0, i + 1).join("/")}`,
      );
    const isLast = i === segments.length - 1;
    if (!isLast) {
      if (!st.isDirectory())
        throw Error(
          `Unsafe staging parent is not a directory: ${segments.slice(0, i + 1).join("/")}`,
        );
    } else if (expect === "dir" && !st.isDirectory()) {
      throw Error(
        `Unsafe staging directory is not a directory: ${segments.join("/")}`,
      );
    } else if (expect === "file" && !st.isFile()) {
      throw Error(
        `Unsafe staging file is not a regular file: ${segments.join("/")}`,
      );
    }
  }
  return current;
}

async function acquireStagingLock(
  workRoot: string,
  sourceRel: readonly string[],
) {
  const sourceRoot = await safeStagingPath(workRoot, sourceRel, "dir");
  await safeStagingPath(workRoot, [...sourceRel, ".lock"], "file");
  const release = await lock(sourceRoot);
  try {
    await safeStagingPath(workRoot, sourceRel, "dir");
  } catch (e) {
    await release();
    throw e;
  }
  return { sourceRoot, release };
}

async function validatePendingFiles(
  workRoot: string,
  sourceRel: readonly string[],
) {
  const pendingFile = await safeStagingPath(
    workRoot,
    [...sourceRel, "pending-handoff.json"],
    "file",
  );
  await safeStagingPath(
    workRoot,
    [...sourceRel, "pending-handoff.json.tmp"],
    "file",
  );
  return pendingFile;
}

async function validateCompletedDir(
  workRoot: string,
  sourceRel: readonly string[],
) {
  const completedDir = await safeStagingPath(
    workRoot,
    [...sourceRel, ".completed"],
    "dir",
  );
  const fetchedPath = await safeStagingPath(
    workRoot,
    [...sourceRel, ".completed", "list-fetched.jsonl"],
    "file",
  );
  return { completedDir, fetchedPath };
}

async function validateRunStaging(
  workRoot: string,
  sourceRel: readonly string[],
  runId: string,
) {
  if (!SAFE_RUN_ID_RE.test(runId))
    throw Error(`Unsafe staging run id: ${runId}`);
  const receipt = await safeStagingPath(
    workRoot,
    [...sourceRel, ".completed", runId + ".json"],
    "file",
  );
  await safeStagingPath(
    workRoot,
    [...sourceRel, ".completed", runId + ".json.tmp"],
    "file",
  );
  const runDir = await safeStagingPath(workRoot, [...sourceRel, runId], "dir");
  await safeStagingPath(workRoot, [...sourceRel, runId, "prepared"], "dir");
  await safeStagingPath(workRoot, [...sourceRel, runId, "records"], "dir");
  for (const name of [...KNOWN_RUN_FILES, "progress.json.tmp"])
    await safeStagingPath(workRoot, [...sourceRel, runId, name], "file");
  return { runDir, receipt };
}

type ValidatedStagedRecord = {
  record: CommittedRecord;
  expectedPrepared: string;
  checkpoint: string;
  recordJson: string;
};

async function validateStagedRecord(
  workRoot: string,
  sourceRel: readonly string[],
  record: CommittedRecord,
): Promise<ValidatedStagedRecord> {
  assertSafeRunIdentity(record.runId, record.recordIndex);
  const stem = recordStem(record.recordIndex);
  const expectedPrepared = await safeStagingPath(
    workRoot,
    [...sourceRel, record.runId, "prepared", stem + ".zip"],
    "file",
  );
  if (record.archivePath !== expectedPrepared)
    throw Error(
      `Unsafe staging path mismatch: expected ${expectedPrepared}, got ${record.archivePath}`,
    );
  const checkpoint = await safeStagingPath(
    workRoot,
    [...sourceRel, record.runId, "progress.json"],
    "file",
  );
  await safeStagingPath(
    workRoot,
    [...sourceRel, record.runId, "progress.json.tmp"],
    "file",
  );
  const recordJson = await safeStagingPath(
    workRoot,
    [...sourceRel, record.runId, "records", stem + ".json"],
    "file",
  );
  await safeStagingPath(
    workRoot,
    [...sourceRel, ".completed", record.runId + ".json"],
    "file",
  );
  return { record, expectedPrepared, checkpoint, recordJson };
}

async function reclaimStagedRecord(
  validated: ValidatedStagedRecord,
  fetchedPath: string,
  isList: boolean,
) {
  const { record, expectedPrepared, checkpoint, recordJson } = validated;
  const progress = await readJson<Progress | null>(checkpoint, null);
  if (progress && progress.ready === record.recordIndex) {
    if (isList) {
      if (!(await fetchedRows(fetchedPath)).has(record.row))
        await appendFile(fetchedPath, record.row + "\n");
    }
    delete progress.ready;
    await writeJson(checkpoint, progress);
  }

  await rm(expectedPrepared, { force: true });
  await rm(recordJson, { force: true });
}

async function reclaimFinishedRun(
  workRoot: string,
  sourceRel: readonly string[],
  runId: string,
  remainingPending: readonly StagedRecord[],
) {
  if (!SAFE_RUN_ID_RE.test(runId)) return;
  if (remainingPending.some((p) => p.runId === runId)) return;
  const receiptPath = await safeStagingPath(
    workRoot,
    [...sourceRel, ".completed", runId + ".json"],
    "file",
  );
  const receipt = await readJson<PrepareRun | null>(receiptPath, null);
  if (!receipt || receipt.more || !receipt.complete) return;

  const runDir = await safeStagingPath(workRoot, [...sourceRel, runId], "dir");
  let topEntries;
  try {
    topEntries = await readdir(runDir, { withFileTypes: true });
  } catch (e) {
    const code = (e as NodeJS.ErrnoException).code;
    if (code === "ENOENT" || code === "ENOTDIR") return;
    throw e;
  }
  if (topEntries.some((e) => !KNOWN_RUN_ENTRIES.has(e.name))) return;
  const byName = new Map(topEntries.map((e) => [e.name, e]));
  const runJson = byName.get("run.json");
  if (!runJson || runJson.isSymbolicLink() || !runJson.isFile()) return;
  for (const name of KNOWN_RUN_FILES) {
    const entry = byName.get(name);
    if (entry && (entry.isSymbolicLink() || !entry.isFile())) return;
  }

  const progress = await readJson<Progress | null>(
    join(runDir, "progress.json"),
    null,
  );
  if (
    progress &&
    (progress.ready !== undefined ||
      progress.failed.length > 0 ||
      progress.next < progress.list.count)
  )
    return;

  const preparedEntry = byName.get("prepared");
  const preparedDir = join(runDir, "prepared");
  if (preparedEntry) {
    if (preparedEntry.isSymbolicLink() || !preparedEntry.isDirectory()) return;
    if ((await readdir(preparedDir)).length > 0) return;
  }

  const recordsEntry = byName.get("records");
  const recordsDir = join(runDir, "records");
  let recordJsons: string[] = [];
  if (recordsEntry) {
    if (recordsEntry.isSymbolicLink() || !recordsEntry.isDirectory()) return;
    const entries = await readdir(recordsDir, { withFileTypes: true });
    if (
      entries.some(
        (e) =>
          e.isSymbolicLink() || !e.isFile() || !RECORD_JSON_RE.test(e.name),
      )
    )
      return;
    recordJsons = entries.map((e) => join(recordsDir, e.name));
  }

  for (const file of recordJsons) await rm(file, { force: true });
  if (recordsEntry) await rmdir(recordsDir).catch(() => {});
  if (preparedEntry) await rmdir(preparedDir).catch(() => {});
  for (const name of KNOWN_RUN_FILES)
    await rm(join(runDir, name), { force: true });
  await rmdir(runDir).catch(() => {});
}

export function sourceWorker(deps: {
  root: string;
  artifacts: ArtifactStore;
  verify: (c: SharedCounty) => Promise<void>;
  gate: (target: PacingTarget, verify: () => Promise<void>) => Gate;
  resolve: ResolveCli;
  sink?: SourceAcquisitionSink;
  dispatchTransform?: (ctx: r.ObjectContext, msg: TransformWakeInput) => void;
  dispatchAssembly?: (ctx: r.ObjectContext, msg: AssemblyRunInput) => void;
  done: (ctx: r.ObjectContext, result: SourceCompletion) => void;
}) {
  return r.object({
    name: "SourceWorker",
    options: { inactivityTimeout: { minutes: 30 }, abortTimeout: { hours: 2 } },
    handlers: {
      status: r.handlers.object.shared(async (ctx: r.ObjectSharedContext) =>
        ctx.get<SourceWorkerStatus>("status"),
      ),
      advance: r.handlers.object.exclusive(
        { ingressPrivate: true },
        async (
          ctx: r.ObjectContext,
          {
            c,
            plan,
            sourceId,
          }: { c: SharedCounty; plan: CountyPlan; sourceId: string },
        ): Promise<void> => {
          const result: SourceCompletion = {
            name: c.county,
            sourceId,
            again: false,
          };
          const planned = Object.hasOwn(plan.sources, sourceId)
            ? plan.sources[sourceId]
            : undefined;
          const revKey = FULL_COMMIT_SHA.test(plan.configCommit)
            ? "rev:" + plan.configCommit
            : undefined;
          const prior = revKey ? await ctx.get<SourceProgress>(revKey) : null;
          const s: SourceProgress = {
            ...prior,
            sourceId,
            mode: planned?.mode,
            configCommit: plan.configCommit,
          };
          const saveStatus = (next: SourceProgress) => {
            if (revKey) ctx.set(revKey, next);
            ctx.set("status", next);
          };
          let retryMs = c.retryMs;
          let retryable = false;
          try {
            if (!c.enabled || !planned) return;
            if (!revKey)
              throw new r.TerminalError(
                "Invalid pinned config commit: " + plan.configCommit,
              );
            const resolved = resolveSourceConfig(c, sourceId);
            retryMs = resolved.retryMs;
            const now = await ctx.date.now();
            if ((s.blockedUntil ?? 0) > now) return void saveStatus(s);
            delete s.blockedUntil;
            delete s.running;

            const verify = () => deps.verify(c);
            const step = async <T>(name: string, fn: () => Promise<T>) => {
              saveStatus({ ...s, running: true });
              const output = await ctx.run(name, async () => {
                try {
                  await verify();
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

            const sourceRel = [
              "prepare-sources",
              c.county,
              sourceId,
              plan.configCommit,
            ];
            const script = [
              "--state",
              c.state,
              "--county",
              plan.scriptCounty,
              "--source",
              sourceId,
            ];
            const target: PacingTarget = {
              county: c.county,
              sourceId,
              site: resolved.site,
              pacing: resolved.pacing,
            };

            const stagedKey = (
              d: Pick<StagedRecord, "runId" | "recordIndex">,
            ) => `${d.runId}\0${d.recordIndex}`;

            const session: PrepareSession = {};

            const runStep = async (
              runId: string,
              date: string,
              loadRows?: () => Promise<object[]>,
            ) => {
              const { release } = await acquireStagingLock(
                deps.root,
                sourceRel,
              );
              try {
                const pendingFile = await validatePendingFiles(
                  deps.root,
                  sourceRel,
                );
                const pending = await readJson<StagedRecord[]>(pendingFile, []);
                if (pending.length) {
                  return {
                    fetched: 0,
                    more: true,
                    retryOnly: false,
                    delivered: pending,
                    drainedPending: true,
                    initialFailed: 0,
                    failedConsumed: 0,
                  };
                }
                const { completedDir } = await validateCompletedDir(
                  deps.root,
                  sourceRel,
                );
                const { runDir, receipt } = await validateRunStaging(
                  deps.root,
                  sourceRel,
                  runId,
                );
                await mkdir(completedDir, { recursive: true });
                const list = await loadRows?.();
                const { cli } = await deps.resolve();
                const gatedCli = paced(
                  pinnedCli(cli, plan.configCommit),
                  deps.gate(target, verify),
                );
                const { fetched, more, retryOnly, stopped } = await prepareRun({
                  county: `${c.county}.${sourceId}`,
                  script,
                  params: resolved.params,
                  from: date,
                  to: date,
                  runDir,
                  cli: gatedCli,
                  cdpUrl: resolved.profileDir
                    ? await localCdpUrl(resolved.profileDir)
                    : undefined,
                  minGapMs: 0,
                  timeoutMs: resolved.timeoutMs,
                  limit: 1,
                  list,
                  session,
                  receipt,
                  onDelivered: async (d) => {
                    await deps.sink?.onRecordPrepared?.({
                      county: c.county,
                      sourceId,
                      runId,
                      plan,
                      ...d,
                    });
                    const entry: StagedRecord = { runId, ...d };
                    if (
                      !pending.some((p) => stagedKey(p) === stagedKey(entry))
                    ) {
                      pending.push(entry);
                      await writeJson(pendingFile, pending);
                    }
                  },
                  log: console.warn,
                });
                if (!more && !pending.length)
                  await reclaimFinishedRun(deps.root, sourceRel, runId, []);
                return {
                  fetched,
                  more,
                  retryOnly,
                  stopped,
                  delivered: pending,
                  initialFailed: session.initialFailed ?? 0,
                  failedConsumed: session.failedConsumed ?? 0,
                };
              } finally {
                await release();
              }
            };

            const ackPendingHandoff = async (
              committed: readonly CommittedRecord[],
            ) => {
              const { release } = await acquireStagingLock(
                deps.root,
                sourceRel,
              );
              try {
                const pendingFile = await validatePendingFiles(
                  deps.root,
                  sourceRel,
                );
                const { fetchedPath } = await validateCompletedDir(
                  deps.root,
                  sourceRel,
                );
                const validated: ValidatedStagedRecord[] = [];
                for (const d of committed)
                  validated.push(
                    await validateStagedRecord(deps.root, sourceRel, d),
                  );
                const pending = await readJson<StagedRecord[]>(pendingFile, []);
                for (const item of validated) {
                  await reclaimStagedRecord(
                    item,
                    fetchedPath,
                    Boolean(resolved.list),
                  );
                }
                const acked = new Set(committed.map(stagedKey));
                const remaining = pending.filter(
                  (d) => !acked.has(stagedKey(d)),
                );
                await writeJson(pendingFile, remaining);
                const runIds = new Set(committed.map((d) => d.runId));
                for (const runId of runIds) {
                  await reclaimFinishedRun(
                    deps.root,
                    sourceRel,
                    runId,
                    remaining,
                  );
                }
              } finally {
                await release();
              }
            };

            const sourceConsumers = sourceConsumersFromPlan(plan, sourceId);
            const canonical = countyFromPlan(plan);
            const trackers = datasetsForSource(plan, sourceId).map((meta) => ({
              meta,
              tracker: ctx.objectClient(
                datasetTracker,
                datasetTrackerKey(
                  canonical.fips,
                  meta.datasetId,
                  plan.configCommit,
                ),
              ),
            }));

            const commitDelivered = async (
              delivered: readonly StagedRecord[],
            ): Promise<CommittedRecord[]> => {
              const { release } = await acquireStagingLock(
                deps.root,
                sourceRel,
              );
              try {
                const pendingFile = await validatePendingFiles(
                  deps.root,
                  sourceRel,
                );
                const pending = await readJson<StagedRecord[]>(pendingFile, []);
                const byKey = new Map(pending.map((p) => [stagedKey(p), p]));
                const committed: CommittedRecord[] = [];
                for (const d of delivered) {
                  const entry = byKey.get(stagedKey(d));
                  let archive = d.archive ?? entry?.archive;
                  if (!archive) {
                    assertSafeRunIdentity(d.runId, d.recordIndex);
                    const expectedPrepared = await safeStagingPath(
                      deps.root,
                      [
                        ...sourceRel,
                        d.runId,
                        "prepared",
                        recordStem(d.recordIndex) + ".zip",
                      ],
                      "file",
                    );
                    if (d.archivePath !== expectedPrepared)
                      throw Error(
                        `Unsafe staging path mismatch: expected ${expectedPrepared}, got ${d.archivePath}`,
                      );
                    const params = {
                      fips: canonical.fips,
                      configCommit: plan.configCommit,
                      sourceId,
                      runId: d.runId,
                      recordIndex: d.recordIndex,
                    };
                    let expected = d.expected ?? entry?.expected;
                    if (!expected) {
                      expected = await inspectArtifactFile(expectedPrepared);
                      if (entry) {
                        entry.expected = expected;
                        await writeJson(pendingFile, pending);
                      }
                    }
                    archive = (await lstat(expectedPrepared).catch(() => null))
                      ? (
                          await deps.artifacts.putSourceArchive(
                            params,
                            expectedPrepared,
                            expected,
                          )
                        ).archive
                      : await deps.artifacts.verifyArchive({
                          kind: "storage",
                          location: sourceArtifactKey(params),
                          ...expected,
                        });
                    if (entry) {
                      entry.archive = archive;
                      await writeJson(pendingFile, pending);
                    }
                  }
                  committed.push({ ...d, archive });
                }
                return committed;
              } finally {
                await release();
              }
            };

            const handoffDelivered = async (
              delivered: readonly StagedRecord[],
            ) => {
              if (!delivered.length) return;
              const committed = await step("commit-artifact", () =>
                commitDelivered(delivered),
              );
              for (const d of committed) {
                const archiveId = sourceArchiveKey({
                  fips: canonical.fips,
                  configCommit: plan.configCommit,
                  sourceId,
                  runId: d.runId,
                  recordIndex: d.recordIndex,
                });
                await ctx.objectClient(inputArchive, archiveId).register({
                  kind: "source",
                  configCommit: plan.configCommit,
                  county: canonical,
                  sourceId,
                  runId: d.runId,
                  recordIndex: d.recordIndex,
                  recordKey: sourceRecordKey({ sourceId, row: d.row }),
                  row: d.row,
                  archive: d.archive,
                  consumers: sourceConsumers,
                });
                for (const { meta, tracker } of trackers) {
                  if (meta.assemble)
                    await tracker.recordSourceInput({
                      meta,
                      sourceId,
                      archiveId,
                    });
                  else {
                    await tracker.recordPassThrough({ meta, archiveId });
                    for (const t of meta.transforms)
                      deps.dispatchTransform?.(ctx, {
                        c,
                        plan,
                        datasetId: meta.datasetId,
                        transformId: t.transformId,
                        publicationGroup: t.publicationGroup,
                      });
                  }
                }
              }
              await step("ack-handoff", () => ackPendingHandoff(committed));
            };

            const prepareAndHandoff = async (
              runId: string,
              date: string,
              loadRows?: () => Promise<object[]>,
            ): Promise<BatchOutcome> => {
              let remaining = resolved.batchSize ?? 10;
              let retryBudget: number | undefined;
              let out: BatchOutcome = { more: false, retryOnly: false };
              while (remaining > 0) {
                const stepRun = await step("prepare", () =>
                  runStep(runId, date, loadRows),
                );
                await handoffDelivered(stepRun.delivered);
                s.prepared = (s.prepared ?? 0) + stepRun.fetched;
                out = stepRun;
                if (stepRun.drainedPending) {
                  remaining -= stepRun.delivered.length;
                  continue;
                }
                remaining--;
                retryBudget =
                  (retryBudget ?? stepRun.initialFailed) -
                  stepRun.failedConsumed;
                if (out.stopped || !out.more) break;
                if (out.retryOnly && retryBudget <= 0) break;
              }
              return out;
            };

            const handoffRunComplete = async () => {
              for (const { meta, tracker } of trackers) {
                if (meta.assemble) {
                  const res = await tracker.markSourceComplete({
                    meta,
                    sourceId,
                  });
                  if (res?.assemblyReady && res.status !== "completed") {
                    deps.dispatchAssembly?.(ctx, {
                      c,
                      plan,
                      datasetId: meta.datasetId,
                    });
                  }
                }
              }
            };

            const applyOutcome = async (
              retries: Retry[],
              retry: Retry | undefined,
              date: string,
              runId: string,
              run: BatchOutcome,
            ) => {
              const end = await ctx.date.now();
              if (run.stopped) {
                s.blockedUntil =
                  end +
                  Math.max(
                    retryMs,
                    (run.stopped.retryAfterSeconds ?? 0) * 1000,
                  );
                return { end, stopped: true };
              }
              if (retry) retries.splice(retries.indexOf(retry), 1);
              const attempt = retry?.attempt ?? 0;
              if (run.retryOnly || (retry && run.more)) {
                retries.push({
                  date,
                  run: runId,
                  attempt: run.retryOnly ? attempt + 1 : 0,
                  due:
                    end +
                    (run.retryOnly
                      ? Math.min(86400000, retryMs * 2 ** attempt)
                      : 0),
                });
              }
              return { end, stopped: false };
            };

            const runStatic = async (
              runId: string,
              loadRows: () => Promise<object[]>,
              onDone: () => void,
            ) => {
              const retries = (s.retries ?? []).filter((r) => r.run === runId);
              const retry = retries.find((r) => r.due <= now);
              if (retries.length && !retry) {
                s.error = "Waiting to retry failed preparation";
                return void saveStatus(s);
              }
              const run = await prepareAndHandoff(runId, runId, loadRows);
              const { stopped } = await applyOutcome(
                retries,
                retry,
                runId,
                runId,
                run,
              );
              if (!stopped) {
                if (!run.more) await handoffRunComplete();
                s.retries = retries;
                if (!run.more) onDone();
                else if (!run.retryOnly) result.again = true;
                else s.error = "Waiting to retry failed preparation";
              }
              saveStatus(s);
            };

            if (resolved.list) {
              const listPath = resolved.list;
              let input: Awaited<ReturnType<typeof readList>> | undefined;
              const progress = await step("list-progress", async () => {
                input = await readList(listPath);
                if (input.id === s.list && s.listDone) return null;
                const { completedDir } = await validateCompletedDir(
                  deps.root,
                  sourceRel,
                );
                const { rows, fetched } = await listRows(
                  input.rows,
                  completedDir,
                );
                let prepared = 0;
                for (const row of rows) if (fetched.has(row)) prepared++;
                return { list: input.id, expected: rows.size, prepared };
              });
              if (!progress) return void saveStatus(s);
              Object.assign(s, progress, { listDone: false });
              const listId = s.list!;
              return await runStatic(
                listId,
                async () => {
                  if (!input) {
                    input = await readList(listPath);
                    if (input.id !== listId) throw Error("List changed");
                  }
                  return input.rows;
                },
                () => {
                  s.listDone = true;
                  s.prepared = s.expected;
                },
              );
            }

            if (planned.mode === "bulk") {
              if (s.bulkDone) return void saveStatus(s);
              const bulkRun = "bulk-" + plan.configCommit;
              s.expected = 1;
              s.prepared = 0;
              return await runStatic(
                bulkRun,
                async () => [{ request_identifier: sourceId, run: bulkRun }],
                () => {
                  s.bulkDone = true;
                  s.prepared = 1;
                },
              );
            }

            // list mode (date windows: recent + backfill + retries)
            if (resolved.backfill && s.pass !== resolved.backfill.pass) {
              s.cursor = resolved.backfill.startFrom;
              s.pass = resolved.backfill.pass;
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
              !fresh || !s.retried
                ? retries.find((r) => r.due <= now)
                : undefined;
            const date = retry?.date ?? fresh;
            if (!date) return void saveStatus(s);
            const runId =
              retry?.run ??
              date +
                (recent ? "-recent-" + recent.through : "-backfill-" + s.pass);
            const run = await prepareAndHandoff(runId, date);
            const { end, stopped } = await applyOutcome(
              retries,
              retry,
              date,
              runId,
              run,
            );
            if (!stopped) {
              const advanceDate = !retry && (!run.more || run.retryOnly);
              const nextCursor =
                advanceDate && !recent ? day(date, -1) : s.cursor;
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
              if (!run.more && !open && !retries.length)
                await handoffRunComplete();
              s.retried = !!retry;
              if (advanceDate) {
                if (!recent) s.cursor = nextCursor;
                else if (nextRecent) s.recent = nextRecent;
                else {
                  s.lastRecent = recent.through;
                  delete s.recent;
                }
              }
              result.again ||= open || retries.some((r) => r.due <= end);
              if (!open && retries.length)
                s.error = "Waiting to retry failed preparation";
            }
            saveStatus(s);
          } catch (e) {
            if (!(e instanceof r.TerminalError)) {
              retryable = true;
              throw e;
            }
            s.error = e.message;
            s.blockedUntil = (await ctx.date.now()) + retryMs;
            saveStatus(s);
          } finally {
            if (!retryable) deps.done(ctx, result);
          }
        },
      ),
    },
  });
}
