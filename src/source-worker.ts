import {
  appendFile,
  lstat,
  mkdir,
  readdir,
  readFile,
  rmdir,
  unlink,
} from "node:fs/promises";
import { basename, join, resolve, sep } from "node:path";
import * as r from "@restatedev/restate-sdk";
import { pathFor } from "./archive.ts";
import {
  inspectArtifactFile,
  type ArtifactIntegrity,
  type ArtifactStore,
} from "./artifact-store.ts";
import { resolveSourceConfig, type SharedInputCountyConfig } from "./config.ts";
import {
  listRows,
  localCdpUrl,
  prepareRun,
  readList,
  type PrepareRun,
  type PrepareSession,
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

type RunCheckpoint = {
  list?: { count?: number };
  next?: number;
  ready?: number;
  failed?: unknown[];
};

const recordStem = (n: number) => String(n).padStart(4, "0");

async function containedStagingPath(sourceRoot: string, rel: string) {
  const target = await pathFor(sourceRoot, rel);
  const resolvedRoot = resolve(sourceRoot);
  if (!resolve(target).startsWith(resolvedRoot + sep))
    throw Error("Staging path escapes source root: " + rel);
  return target;
}

async function ensureListRowFetched(completedDir: string, row: string) {
  const fetchedPath = join(completedDir, "list-fetched.jsonl");
  const text = await readFile(fetchedPath, "utf8").catch((e) => {
    if ((e as NodeJS.ErrnoException).code === "ENOENT") return "";
    throw e;
  });
  const lines = new Set(text.split("\n").filter(Boolean));
  if (!lines.has(row)) {
    await mkdir(completedDir, { recursive: true });
    await appendFile(fetchedPath, row + "\n");
  }
}

async function unlinkRegularIfExists(filePath: string) {
  let st;
  try {
    st = await lstat(filePath);
  } catch (e) {
    if ((e as NodeJS.ErrnoException).code === "ENOENT") return;
    throw e;
  }
  if (st.isSymbolicLink() || !st.isFile())
    throw Error("Refusing to unlink non-regular staging file: " + filePath);
  await unlink(filePath).catch((e) => {
    if ((e as NodeJS.ErrnoException).code !== "ENOENT") throw e;
  });
}

async function reclaimStagedRecord(
  sourceRoot: string,
  completedDir: string,
  record: CommittedRecord,
  isList: boolean,
) {
  if (
    !SAFE_RUN_ID_RE.test(record.runId) ||
    !Number.isInteger(record.recordIndex) ||
    record.recordIndex < 1
  )
    throw Error(
      `Unsafe staging identity for ${record.runId}#${String(record.recordIndex)}`,
    );
  const stem = recordStem(record.recordIndex);
  const expectedPrepared = await containedStagingPath(
    sourceRoot,
    join(record.runId, "prepared", stem + ".zip"),
  );
  if (record.archivePath !== expectedPrepared)
    throw Error(
      `Unsafe staging path mismatch: expected ${expectedPrepared}, got ${record.archivePath}`,
    );

  const checkpoint = await containedStagingPath(
    sourceRoot,
    join(record.runId, "progress.json"),
  );
  const progress = await readJson<RunCheckpoint | null>(checkpoint, null);
  if (progress && progress.ready === record.recordIndex) {
    if (isList) await ensureListRowFetched(completedDir, record.row);
    delete progress.ready;
    await writeJson(checkpoint, progress);
  }

  let st;
  try {
    st = await lstat(expectedPrepared);
  } catch (e) {
    if ((e as NodeJS.ErrnoException).code !== "ENOENT") throw e;
    st = null;
  }
  if (st) {
    if (st.isSymbolicLink() || !st.isFile())
      throw Error(
        "Refusing to reclaim non-regular staging archive: " + expectedPrepared,
      );
    if (st.size !== record.archive.bytes)
      throw Error(
        "Staged archive size mismatch before reclaim: " + expectedPrepared,
      );
    const actual = await inspectArtifactFile(
      expectedPrepared,
      "staged archive",
    );
    if (
      actual.bytes !== record.archive.bytes ||
      actual.sha256 !== record.archive.sha256
    )
      throw Error(
        "Staged archive digest mismatch before reclaim: " + expectedPrepared,
      );
    await unlink(expectedPrepared).catch((e) => {
      if ((e as NodeJS.ErrnoException).code !== "ENOENT") throw e;
    });
  }

  const recordJson = await containedStagingPath(
    sourceRoot,
    join(record.runId, "records", stem + ".json"),
  );
  await unlinkRegularIfExists(recordJson);
}

async function reclaimFinishedRun(
  sourceRoot: string,
  completedDir: string,
  runId: string,
  remainingPending: readonly StagedRecord[],
) {
  if (!SAFE_RUN_ID_RE.test(runId)) return;
  if (remainingPending.some((p) => p.runId === runId)) return;
  const receipt = await readJson<PrepareRun | null>(
    join(completedDir, runId + ".json"),
    null,
  );
  if (!receipt || receipt.more || !receipt.complete) return;

  const runDir = await containedStagingPath(sourceRoot, runId);
  const runStat = await lstat(runDir).catch(() => null);
  if (!runStat || runStat.isSymbolicLink() || !runStat.isDirectory()) return;

  const runJsonStat = await lstat(join(runDir, "run.json")).catch(() => null);
  if (!runJsonStat || runJsonStat.isSymbolicLink() || !runJsonStat.isFile())
    return;

  const progress = await readJson<RunCheckpoint | null>(
    join(runDir, "progress.json"),
    null,
  );
  if (progress) {
    if (
      progress.ready !== undefined ||
      (progress.failed?.length ?? 0) > 0 ||
      (typeof progress.list?.count === "number" &&
        (progress.next ?? 0) < progress.list.count)
    )
      return;
  }

  const topEntries = await readdir(runDir, { withFileTypes: true });
  if (topEntries.some((e) => !KNOWN_RUN_ENTRIES.has(e.name))) return;

  const preparedDir = join(runDir, "prepared");
  const preparedStat = await lstat(preparedDir).catch(() => null);
  if (preparedStat) {
    if (preparedStat.isSymbolicLink() || !preparedStat.isDirectory()) return;
    if ((await readdir(preparedDir)).length > 0) return;
  }

  const recordsDir = join(runDir, "records");
  const recordsStat = await lstat(recordsDir).catch(() => null);
  let recordJsons: string[] = [];
  if (recordsStat) {
    if (recordsStat.isSymbolicLink() || !recordsStat.isDirectory()) return;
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

  for (const file of recordJsons) await unlinkRegularIfExists(file);
  if (recordsStat) await rmdir(recordsDir).catch(() => {});
  if (preparedStat) await rmdir(preparedDir).catch(() => {});
  for (const name of KNOWN_RUN_FILES)
    await unlinkRegularIfExists(join(runDir, name));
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

            const sourceRoot = join(
              deps.root,
              "prepare-sources",
              c.county,
              sourceId,
              plan.configCommit,
            );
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

            const pendingFile = join(sourceRoot, "pending-handoff.json");
            const stagedKey = (
              d: Pick<StagedRecord, "runId" | "recordIndex">,
            ) => `${d.runId}\0${d.recordIndex}`;

            const session: PrepareSession = {};

            const runStep = async (
              runId: string,
              date: string,
              loadRows?: () => Promise<object[]>,
            ) => {
              const release = await lock(sourceRoot);
              try {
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
                const dir = join(sourceRoot, runId);
                const completed = join(sourceRoot, ".completed");
                await mkdir(completed, { recursive: true });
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
                  runDir: dir,
                  cli: gatedCli,
                  cdpUrl: resolved.profileDir
                    ? await localCdpUrl(resolved.profileDir)
                    : undefined,
                  minGapMs: 0,
                  timeoutMs: resolved.timeoutMs,
                  limit: 1,
                  list,
                  session,
                  receipt: join(completed, basename(dir) + ".json"),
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
                  await reclaimFinishedRun(sourceRoot, completed, runId, []);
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
              const release = await lock(sourceRoot);
              try {
                const completedDir = join(sourceRoot, ".completed");
                const pending = await readJson<StagedRecord[]>(pendingFile, []);
                for (const d of committed) {
                  await reclaimStagedRecord(
                    sourceRoot,
                    completedDir,
                    d,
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
                    sourceRoot,
                    completedDir,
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
              const release = await lock(sourceRoot);
              try {
                const pending = await readJson<StagedRecord[]>(pendingFile, []);
                const byKey = new Map(pending.map((p) => [stagedKey(p), p]));
                const committed: CommittedRecord[] = [];
                for (const d of delivered) {
                  const entry = byKey.get(stagedKey(d));
                  let archive = d.archive ?? entry?.archive;
                  if (!archive) {
                    const params = {
                      fips: canonical.fips,
                      configCommit: plan.configCommit,
                      sourceId,
                      runId: d.runId,
                      recordIndex: d.recordIndex,
                    };
                    let expected = d.expected ?? entry?.expected;
                    if (!expected) {
                      expected = await inspectArtifactFile(d.archivePath);
                      if (entry) {
                        entry.expected = expected;
                        await writeJson(pendingFile, pending);
                      }
                    }
                    archive = (await lstat(d.archivePath).catch(() => null))
                      ? (
                          await deps.artifacts.putSourceArchive(
                            params,
                            d.archivePath,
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
                const { rows, fetched } = await listRows(
                  input.rows,
                  join(sourceRoot, ".completed"),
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
