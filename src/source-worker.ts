import { mkdir, rm } from "node:fs/promises";
import { basename, join } from "node:path";
import * as r from "@restatedev/restate-sdk";
import { resolveSourceConfig, type SharedInputCountyConfig } from "./config.ts";
import { listRows, localCdpUrl, prepareRun, readList } from "./cli-prepare.ts";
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
  sourceConsumersFromPlan,
} from "./input-state.ts";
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
  recordIndex: number;
  row: string;
  archivePath: string;
};
type PendingHandoff = {
  records: StagedRecord[];
};
type Retry = { date: string; run: string; due: number; attempt: number };
type SourceProgress = SourceWorkerStatus & {
  pass?: string;
  retries?: Retry[];
  retried?: boolean;
  list?: string;
  listDone?: boolean;
  bulkDone?: boolean;
};

export function sourceWorker(deps: {
  root: string;
  verify: (c: SharedCounty) => Promise<void>;
  gate: (target: PacingTarget, verify: () => Promise<void>) => Gate;
  resolve: ResolveCli;
  sink?: SourceAcquisitionSink;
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

            const handoffPath = (runId: string) =>
              join(
                sourceRoot,
                ".handoff",
                basename(join(sourceRoot, runId)) + ".json",
              );

            const runBatch = async (
              runId: string,
              date: string,
              loadRows?: () => Promise<object[]>,
            ) => {
              const release = await lock(sourceRoot);
              try {
                const dir = join(sourceRoot, runId);
                const completed = join(sourceRoot, ".completed");
                const handoffDir = join(sourceRoot, ".handoff");
                await mkdir(completed, { recursive: true });
                await mkdir(handoffDir, { recursive: true });
                const pendingFile = handoffPath(runId);
                const receiptPath = join(completed, basename(dir) + ".json");
                const savedPending = await readJson<PendingHandoff | null>(
                  pendingFile,
                  null,
                );
                const pending = savedPending?.records ?? [];
                const limit = resolved.batchSize ?? 10;
                if (pending.length >= limit) {
                  const done = await readJson<{ complete?: boolean } | null>(
                    receiptPath,
                    null,
                  );
                  const drainedAll = !!done && pending.length === limit;
                  return {
                    fetched: 0,
                    more: !drainedAll,
                    retryOnly: false,
                    stopped: undefined,
                    complete: drainedAll ? !!done.complete : false,
                    delivered: pending.slice(0, limit),
                  };
                }
                const list = loadRows ? await loadRows() : undefined;
                const { cli } = await deps.resolve();
                const gatedCli = paced(
                  pinnedCli(cli, plan.configCommit),
                  deps.gate(target, verify),
                );
                const { fetched, more, retryOnly, stopped, complete } =
                  await prepareRun({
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
                    limit: limit - pending.length,
                    list,
                    receipt: receiptPath,
                    onDelivered: async (d) => {
                      await deps.sink?.onRecordPrepared?.({
                        county: c.county,
                        sourceId,
                        runId,
                        plan,
                        ...d,
                      });
                      if (
                        !pending.some((p) => p.recordIndex === d.recordIndex)
                      ) {
                        pending.push(d);
                        await writeJson(pendingFile, { records: pending });
                      }
                    },
                    log: console.warn,
                  });
                const delivered = pending.slice(0, limit);
                const hasMorePending = pending.length > delivered.length;
                return {
                  fetched,
                  more: hasMorePending ? true : more,
                  retryOnly: hasMorePending ? false : retryOnly,
                  stopped,
                  complete: hasMorePending ? false : complete,
                  delivered,
                };
              } finally {
                await release();
              }
            };

            const ackPendingHandoff = async (
              runId: string,
              delivered: readonly StagedRecord[],
            ) => {
              const release = await lock(sourceRoot);
              try {
                const pendingFile = handoffPath(runId);
                const savedPending = await readJson<PendingHandoff | null>(
                  pendingFile,
                  null,
                );
                if (!savedPending?.records.length) return;
                const acked = new Set(delivered.map((d) => d.recordIndex));
                const remaining = savedPending.records.filter(
                  (d) => !acked.has(d.recordIndex),
                );
                if (remaining.length)
                  await writeJson(pendingFile, { records: remaining });
                else await rm(pendingFile, { force: true });
              } finally {
                await release();
              }
            };

            const affectedDatasets = datasetsForSource(plan, sourceId);
            const sourceConsumers = sourceConsumersFromPlan(plan, sourceId);
            const canonical = countyFromPlan(plan);

            const handoffDelivered = async (
              runId: string,
              delivered: readonly StagedRecord[],
            ) => {
              if (!delivered.length) return;
              for (const d of delivered) {
                const archiveId = sourceArchiveKey({
                  fips: canonical.fips,
                  configCommit: plan.configCommit,
                  sourceId,
                  runId,
                  recordIndex: d.recordIndex,
                });
                await ctx.objectClient(inputArchive, archiveId).register({
                  kind: "source",
                  configCommit: plan.configCommit,
                  county: canonical,
                  sourceId,
                  runId,
                  recordIndex: d.recordIndex,
                  recordKey: String(d.recordIndex),
                  row: d.row,
                  archive: { kind: "local", location: d.archivePath },
                  consumers: sourceConsumers,
                });
                for (const meta of affectedDatasets) {
                  const dsKey = datasetTrackerKey(
                    canonical.fips,
                    meta.datasetId,
                    plan.configCommit,
                  );
                  if (meta.assemble) {
                    await ctx
                      .objectClient(datasetTracker, dsKey)
                      .recordSourceInput({ meta, sourceId, archiveId });
                  } else {
                    await ctx
                      .objectClient(datasetTracker, dsKey)
                      .recordPassThrough({ meta, archiveId });
                  }
                }
              }
              await step("ack-handoff", () =>
                ackPendingHandoff(runId, delivered),
              );
            };

            const handoffRunComplete = async (
              runId: string,
              sourceComplete: boolean,
            ) => {
              for (const meta of affectedDatasets) {
                if (!meta.assemble) continue;
                const dsKey = datasetTrackerKey(
                  canonical.fips,
                  meta.datasetId,
                  plan.configCommit,
                );
                await ctx
                  .objectClient(datasetTracker, dsKey)
                  .markSourceComplete({
                    meta,
                    sourceId,
                    runId,
                    sourceComplete,
                  });
              }
            };

            const applyOutcome = async (
              retries: Retry[],
              retry: Retry | undefined,
              date: string,
              runId: string,
              run: Awaited<ReturnType<typeof runBatch>>,
            ) => {
              s.prepared =
                (s.prepared ?? 0) +
                (resolved.list
                  ? run.fetched
                  : Math.max(run.fetched, run.delivered.length));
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
              const run = await step("prepare", () =>
                runBatch(runId, runId, loadRows),
              );
              await handoffDelivered(runId, run.delivered);
              const { stopped } = await applyOutcome(
                retries,
                retry,
                runId,
                runId,
                run,
              );
              if (!stopped) {
                if (!run.more && run.complete)
                  await handoffRunComplete(runId, true);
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
            const run = await step("prepare", () => runBatch(runId, date));
            await handoffDelivered(runId, run.delivered);
            const { end, stopped } = await applyOutcome(
              retries,
              retry,
              date,
              runId,
              run,
            );
            if (!stopped) {
              const nextCursor =
                !retry && (!run.more || run.retryOnly) && !recent
                  ? day(date, -1)
                  : s.cursor;
              const nextRecent =
                !retry && (!run.more || run.retryOnly) && recent
                  ? date > recent.from
                    ? { ...recent, to: day(date, -1) }
                    : undefined
                  : s.recent;
              const nextHistory =
                resolved.backfill &&
                nextCursor &&
                nextCursor >= resolved.backfill.through;
              const open = !!(resolved.recent && nextRecent) || !!nextHistory;
              if (!run.more && run.complete)
                await handoffRunComplete(runId, !open && !retries.length);
              s.retried = !!retry;
              if (!retry && (!run.more || run.retryOnly)) {
                if (!recent) s.cursor = nextCursor;
                else if (date > recent.from) recent.to = day(date, -1);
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
