import { createHash } from "node:crypto";
import { mkdir } from "node:fs/promises";
import { basename, join } from "node:path";
import * as r from "@restatedev/restate-sdk";
import { resolveSourceConfig, type SharedInputCountyConfig } from "./config.ts";
import { listRows, localCdpUrl, prepareRun, readList } from "./cli-prepare.ts";
import {
  pinnedCli,
  sourcePaths,
  type CountyPlan,
  type SourceAcquisitionSink,
  type SourceMode,
} from "./county-plan.ts";
import { lock, type Cli } from "./mortgage-publish.ts";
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
  fetched?: boolean;
};

type SourceProgress = SourceWorkerStatus & {
  pass?: string;
  retries?: { date: string; run: string; due: number; attempt: number }[];
  retried?: boolean;
  list?: string;
  listDone?: boolean;
  bulkRun?: string;
  bulkDone?: boolean;
};

function paced(cli: Cli, gate: Gate): Cli {
  return async (args, timeout, env) => {
    const id = await gate.acquire().catch(() => null);
    if (!id) return { ok: false, report: { error_kind: "rate_limited" } };
    let status = 500;
    let retryAfter: string | undefined;
    try {
      const response = await cli(args, timeout, env);
      const report = response.report as {
        error_kind?: string;
        retry_after?: string;
        retry_after_seconds?: number;
      };
      if (response.ok) status = 200;
      else if (report?.error_kind === "rate_limited") {
        status = 429;
        retryAfter =
          report.retry_after ?? report.retry_after_seconds?.toString();
      }
      return response;
    } finally {
      await gate.release(id, status, retryAfter);
    }
  };
}

function recordKeyFor(row: string): string {
  try {
    const parsed = JSON.parse(row) as { request_identifier?: unknown };
    if (
      typeof parsed?.request_identifier === "string" &&
      parsed.request_identifier.trim()
    )
      return parsed.request_identifier;
  } catch {}
  return createHash("sha256").update(row).digest("hex");
}

function datasetsForSource(plan: CountyPlan, sourceId: string): string[] {
  return Object.entries(plan.datasets)
    .filter(([, dataset]) => dataset.sources.includes(sourceId))
    .map(([datasetId]) => datasetId);
}

export function sourceWorker(deps: {
  root: string;
  verify: (
    c: SharedCounty,
    plan: CountyPlan,
    sourceId: string,
  ) => Promise<void>;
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
          const prior = (await ctx.get<SourceProgress>("status")) ?? {};
          const s: SourceProgress = {
            ...prior,
            sourceId,
            mode: planned?.mode,
            configCommit: plan.configCommit,
          };
          let retryMs = c.retryMs;
          try {
            if (!c.enabled || !planned) return;
            const resolved = resolveSourceConfig(c, sourceId);
            retryMs = resolved.retryMs;
            const now = await ctx.date.now();
            if ((s.blockedUntil ?? 0) > now) return;
            delete s.blockedUntil;
            delete s.running;

            const verify = () => deps.verify(c, plan, sourceId);
            const step = async <T>(name: string, fn: () => Promise<T>) => {
              ctx.set("status", { ...s, running: true });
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

            const { sourceRoot } = sourcePaths(deps.root, c.county, sourceId);
            const script = [
              "--state",
              c.state,
              "--county",
              plan.scriptCounty,
              "--source",
              sourceId,
            ];
            const datasets = datasetsForSource(plan, sourceId);
            const target: PacingTarget = {
              county: c.county,
              sourceId,
              site: resolved.site,
              pacing: resolved.pacing,
            };

            const runBatch = async (
              runId: string,
              range: { from: string; to: string },
              list?: object[],
            ) => {
              const dir = join(sourceRoot, runId);
              const completed = join(sourceRoot, ".completed");
              await mkdir(completed, { recursive: true });
              const { cli } = await deps.resolve();
              const gatedCli = paced(
                pinnedCli(cli, plan.configCommit),
                deps.gate(target, verify),
              );
              return prepareRun({
                county: `${c.county}.${sourceId}`,
                script,
                params: resolved.params,
                ...range,
                runDir: dir,
                cli: gatedCli,
                cdpUrl: resolved.profileDir
                  ? await localCdpUrl(resolved.profileDir)
                  : undefined,
                minGapMs: 0,
                timeoutMs: resolved.timeoutMs,
                limit: resolved.batchSize ?? 10,
                list,
                receipt: join(completed, basename(dir) + ".json"),
                onDelivered: deps.sink?.onRecordPrepared
                  ? async ({ recordIndex, row, archivePath }) => {
                      await deps.sink!.onRecordPrepared!({
                        county: c.county,
                        canonicalCounty: plan.county,
                        state: c.state,
                        fips: plan.fips,
                        sourceId,
                        sourceMode: planned.mode,
                        configCommit: plan.configCommit,
                        runId,
                        recordIndex,
                        recordKey: recordKeyFor(row),
                        archivePath,
                        datasets,
                      });
                    }
                  : undefined,
                log: console.warn,
              });
            };

            const notifyBatch = async (fetched: number) => {
              if (fetched > 0 && deps.sink?.onSourceBatchCompleted) {
                await step("batch-notify", async () => {
                  await deps.sink!.onSourceBatchCompleted!({
                    county: c.county,
                    sourceId,
                    configCommit: plan.configCommit,
                    plan,
                    fetched,
                  });
                });
              }
            };

            const finishStaticRun = async (
              runId: string,
              retries: NonNullable<SourceProgress["retries"]>,
              retry: NonNullable<SourceProgress["retries"]>[number] | undefined,
              run: {
                fetched: number;
                more: boolean;
                retryOnly: boolean;
                stopped?: {
                  reason: "rate_limited";
                  retryAfterSeconds?: number;
                };
              },
              onComplete: () => void,
            ) => {
              s.prepared = (s.prepared ?? 0) + run.fetched;
              result.fetched = run.fetched > 0;
              await notifyBatch(run.fetched);
              const end = await ctx.date.now();
              if (run.stopped) {
                s.blockedUntil =
                  end +
                  Math.max(
                    retryMs,
                    (run.stopped.retryAfterSeconds ?? 0) * 1000,
                  );
              } else {
                const remaining = retry
                  ? retries.filter((r) => r !== retry)
                  : [...retries];
                const attempt = retry?.attempt ?? 0;
                if (run.retryOnly || (retry && run.more)) {
                  remaining.push({
                    date: runId,
                    run: runId,
                    attempt: run.retryOnly ? attempt + 1 : 0,
                    due:
                      end +
                      (run.retryOnly
                        ? Math.min(86400000, retryMs * 2 ** attempt)
                        : 0),
                  });
                }
                s.retries = remaining;
                if (!run.more) onComplete();
                else if (!run.retryOnly) result.again = true;
                else s.error = "Waiting to retry failed preparation";
              }
              ctx.set("status", s);
            };

            if (
              planned.mode === "direct" ||
              (planned.mode === "bulk" && resolved.list)
            ) {
              const listPath = resolved.list;
              if (!listPath)
                throw new r.TerminalError(
                  `${sourceId} direct mode requires a CSV list file`,
                );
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
              if (!progress) {
                ctx.set("status", s);
                return;
              }
              Object.assign(s, progress, { listDone: false });
              const listId = s.list!;
              const retries = (s.retries ?? []).filter((r) => r.run === listId);
              const retry = retries.find((r) => r.due <= now);
              if (retries.length && !retry) {
                s.error = "Waiting to retry failed preparation";
                ctx.set("status", s);
                return;
              }
              const run = await step("prepare", async () => {
                const release = await lock(sourceRoot);
                try {
                  if (!input) {
                    input = await readList(listPath);
                    if (input.id !== listId) throw Error("List changed");
                  }
                  const { fetched, more, retryOnly, stopped } = await runBatch(
                    listId,
                    { from: listId, to: listId },
                    input.rows,
                  );
                  return { fetched, more, retryOnly, stopped };
                } finally {
                  await release();
                }
              });
              await finishStaticRun(listId, retries, retry, run, () => {
                s.listDone = true;
                s.prepared = s.expected;
              });
              return;
            }

            if (planned.mode === "bulk") {
              const bulkRun =
                "bulk-" +
                createHash("sha256")
                  .update(
                    JSON.stringify({
                      sourceId,
                      configCommit: plan.configCommit,
                      params: resolved.params,
                    }),
                  )
                  .digest("hex")
                  .slice(0, 12);
              if (s.bulkRun === bulkRun && s.bulkDone) {
                ctx.set("status", s);
                return;
              }
              s.bulkRun = bulkRun;
              s.bulkDone = false;
              s.expected = 1;
              const retries = (s.retries ?? []).filter(
                (r) => r.run === bulkRun,
              );
              const retry = retries.find((r) => r.due <= now);
              if (retries.length && !retry) {
                s.error = "Waiting to retry failed preparation";
                ctx.set("status", s);
                return;
              }
              const run = await step("prepare", async () => {
                const release = await lock(sourceRoot);
                try {
                  const { fetched, more, retryOnly, stopped } = await runBatch(
                    bulkRun,
                    { from: bulkRun, to: bulkRun },
                    [{ request_identifier: sourceId }],
                  );
                  return { fetched, more, retryOnly, stopped };
                } finally {
                  await release();
                }
              });
              await finishStaticRun(bulkRun, retries, retry, run, () => {
                s.bulkDone = true;
                s.prepared = 1;
              });
              return;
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
            if (!date) return;
            const runId =
              retry?.run ??
              date +
                (recent ? "-recent-" + recent.through : "-backfill-" + s.pass);
            const run = await step("prepare", async () => {
              const release = await lock(sourceRoot);
              try {
                const { fetched, more, retryOnly, stopped } = await runBatch(
                  runId,
                  { from: date, to: date },
                );
                return { fetched, more, retryOnly, stopped };
              } finally {
                await release();
              }
            });
            s.prepared = (s.prepared ?? 0) + run.fetched;
            result.fetched = run.fetched > 0;
            await notifyBatch(run.fetched);
            const end = await ctx.date.now();
            if (run.stopped) {
              s.blockedUntil =
                end +
                Math.max(retryMs, (run.stopped.retryAfterSeconds ?? 0) * 1000);
            } else {
              s.retried = !!retry;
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
              if (!retry && (!run.more || run.retryOnly)) {
                if (!recent) s.cursor = day(date, -1);
                else if (date > recent.from) recent.to = day(date, -1);
                else {
                  s.lastRecent = recent.through;
                  delete s.recent;
                }
              }
              const open = !!(resolved.recent && s.recent) || !!history();
              result.again ||= open || retries.some((r) => r.due <= end);
              if (!open && retries.length)
                s.error = "Waiting to retry failed preparation";
            }
            ctx.set("status", s);
          } catch (e) {
            if (!(e instanceof r.TerminalError)) throw e;
            s.error = e.message;
            s.blockedUntil = (await ctx.date.now()) + retryMs;
            ctx.set("status", s);
          } finally {
            deps.done(ctx, result);
          }
        },
      ),
    },
  });
}
