import type { PublicationStorage } from "./build-space.ts";
import * as r from "@restatedev/restate-sdk";
import { join } from "node:path";
import { settingsOf, type County } from "./config.ts";
import type { Gate } from "./runner.ts";
import {
  paths,
  publishSnapshot,
  transformBatch,
  type ResolveCli,
} from "./publish-run.ts";
import {
  Blocked,
  publishTimeouts,
  lock,
  type AtlasClient,
  type Cli,
} from "./mortgage-publish.ts";
import { due, type DueState } from "./publish-schedule.ts";
import { dateRecords } from "./cli-publish.ts";
import { listRows, readList } from "./cli-prepare.ts";
import { prepareBatch, sharedCli } from "./prepare-cli.ts";
import {
  day,
  HELD_BACKFILL,
  holdBackfill,
  retryUnlisted,
  schedule,
  type Window,
} from "./schedule.ts";

export type WorkerStatus = {
  cursor?: string;
  recent?: Window & { through: string };
  lastRecent?: string;
  blockedUntil?: number;
  error?: string;
  running?: boolean;
  expected?: number;
  outsideList?: number;
  prepared?: number;
  validated?: number;
  published?: number;
};
export type Stage = "prepare" | "transform" | "publish";
// Some records in the last transform batch failed; the rest went on. Not a
// stop: the transformer keeps working and retries them on its next pass.
export const recordFailures = "Transform or validation failed";
// What a worker reads from the fleet's last reconcile.
export type FleetStatus = {
  draining?: boolean;
  counties?: Record<string, string>;
  settings?: Record<string, string>;
  /** The staged release and since when an update waits. */
  update?: { version: string; since: number };
};
// Until the first reconcile there is nothing to stop for. A site hold stops
// only network work; disabling or changing the county stops every stage.
export function continues(fleet: FleetStatus | null, c: County, stage: Stage) {
  // An update waits for every worker to hand back.
  if (fleet?.draining) return false;
  if (!fleet?.counties) return true;
  const verdict = fleet.counties[c.county];
  if (!verdict || verdict === "disabled") return false;
  if (fleet.settings && fleet.settings[c.county] !== settingsOf(c))
    return false;
  return (
    stage !== "prepare" ||
    !["challenge", "cooldown", "disk-pressure", "migrating"].includes(verdict)
  );
}
export type Completion = {
  name: string;
  stage: Stage;
  again?: boolean;
  fetched?: boolean;
};
type Progress = WorkerStatus &
  DueState & {
    group?: string;
    pass?: string;
    retries?: {
      date: string;
      run: string;
      due: number;
      attempt: number;
      listed?: boolean;
    }[];
    /** Set at the end of a turn, so a release that replays one never differs. */
    holding?: boolean;
    retried?: boolean;
    list?: string; // content ID of the current list
    listDone?: boolean;
  };

// One permit per CLI portal operation, shared with other counties on this site.
export function paced(cli: Cli, gate: Gate): Cli {
  return async (args, timeout, env) => {
    const id = await gate.acquire().catch(() => null);
    if (!id)
      return {
        ok: false,
        report: { error_kind: "rate_limited", unasked: true },
      };
    let status: number | "refused" = 500;
    let retryAfter: string | undefined;
    try {
      const response = await cli(args, timeout, env);
      const report = response.report as {
        error_kind?: string;
        http_status?: number;
        retry_after?: string;
        retry_after_seconds?: number;
      };
      if (response.ok) status = 200;
      else if (report?.http_status === 403) status = "refused";
      else if (report?.error_kind === "rate_limited") {
        status = 429;
        retryAfter =
          report.retry_after ?? report.retry_after_seconds?.toString();
      }
      return response;
    } finally {
      // What was downloaded still counts: an unreturned slot frees itself.
      await gate
        .release(id, status, retryAfter)
        .catch((e) => console.warn("Pacer release failed:", String(e)));
    }
  };
}

export function miningWorker(deps: {
  root: string;
  // Every tenth batch, whether the fleet's last checks let this worker go on.
  check?: (ctx: r.ObjectContext, c: County, stage: Stage) => Promise<boolean>;
  /** Whether an update waits for this batch and nothing else. */
  updating?: () => boolean;
  verify: (c: County) => Promise<void>;
  gate: (c: County) => Gate;
  resolve?: ResolveCli;
  atlas?: AtlasClient;
  publicationStorage?: () => Promise<PublicationStorage>;
  limitPublish?: <T>(fn: () => Promise<T>) => Promise<T>;
  done: (ctx: r.ObjectContext, result: Completion) => void;
}) {
  const resolve = sharedCli(deps.root, deps.resolve);
  const runPublishLimited = <T>(fn: () => Promise<T>): Promise<T> =>
    deps.limitPublish ? deps.limitPublish(fn) : fn();
  async function prepare(
    ctx: r.ObjectContext,
    c: County,
    s: Progress,
    now: number,
    result: Completion,
    step: <T>(fn: () => Promise<T>) => Promise<T>,
  ) {
    const path = c.prepare!.list;
    const dateRetries = () =>
      s.retries?.filter((r) => !r.run.startsWith("list-")) ?? [];
    const { prepareRoot, work } = paths(deps.root, c);
    let input: Awaited<ReturnType<typeof readList>> | undefined;
    if (path) {
      // Resume from delivered rows even if the last batch died before
      // reporting its count. Only counts and the content ID enter Restate.
      const progress = await step(async () => {
        input = await readList(path);
        if (input.id === s.list && s.listDone) return;
        const { rows, fetched } = await listRows(
          input.rows,
          join(prepareRoot, ".completed"),
        );
        let prepared = 0;
        for (const row of rows) if (fetched.has(row)) prepared++;
        return {
          list: input.id,
          expected: rows.size,
          prepared,
          outsideList:
            input.id === s.list && s.outsideList !== undefined
              ? s.outsideList
              : fetched.size -
                prepared +
                (await dateRecords(prepareRoot, work)),
        };
      });
      if (!progress) return void ctx.set("status", s);
      Object.assign(s, progress, { listDone: false });
    } else if (s.list || s.retries?.[0]?.run.startsWith("list-")) {
      // A list ID cannot be retried as a date. Keep the date cursors so
      // returning to a backfill resumes it at its previous position.
      delete s.list;
      delete s.listDone;
      delete s.expected;
      delete s.outsideList;
      s.retries = dateRetries();
      if (s.retries.length) s.error = "Waiting to retry failed preparation";
      else delete s.error;
      ctx.set("status", s);
    }
    const list = s.list;
    if (c.backfill && s.pass !== c.backfill.pass) {
      s.cursor = c.backfill.startFrom;
      s.pass = c.backfill.pass;
      delete s.holding;
    }
    if (c.recent && !s.recent) {
      const window = schedule(c.recent, now, s.lastRecent);
      // The run date is the first open day. Only list completed local days.
      if (window)
        s.recent = {
          from: s.lastRecent ?? day(window.from, -1),
          to: day(window.to, -1),
          through: window.to,
        };
    }
    const recent = c.recent && s.recent;
    const history = () =>
      c.backfill && !s.holding && s.cursor && s.cursor >= c.backfill.through
        ? s.cursor
        : undefined;
    const retries = list
      ? (s.retries?.filter((r) => r.run === list) ?? [])
      : (s.retries ??= []);
    const fresh = list && !retries.length ? list : (recent?.to ?? history());
    const retry =
      !fresh || !s.retried ? retries.find((r) => r.due <= now) : undefined;
    const date = retry?.date ?? fresh;
    if (!date) {
      if (list) {
        s.error = "Waiting to retry failed preparation";
        ctx.set("status", s);
      }
      return;
    }
    const name =
      retry?.run ??
      list ??
      date + (recent ? "-recent-" + recent.through : "-backfill-" + s.pass);
    const dir = join(prepareRoot, name);
    const run = await step(async () => {
      const release = await lock(prepareRoot);
      try {
        // A replay may have the journaled ID but no in-memory rows.
        if (path && !input) {
          input = await readList(path);
          if (input.id !== list) throw Error("List changed");
        }
        const { cli } = await resolve();
        const batch = await prepareBatch(
          c,
          dir,
          { from: date, to: date },
          {
            limit: c.prepare!.batchSize ?? 10,
            list: input?.rows,
            cli: paced(cli, deps.gate(c)),
          },
          console.warn,
        );
        const { fetched, more, retryOnly, stopped, complete } = batch;
        return { fetched, more, retryOnly, stopped, complete };
      } finally {
        await release();
      }
    });
    s.prepared = (s.prepared ?? 0) + run.fetched;
    result.fetched = run.fetched > 0;
    const end = await ctx.date.now();
    // Alternate retries with new batches so one bad record cannot stall a backfill.
    const unasked = run.stopped?.unasked;
    if (!unasked) s.retried = !!retry;
    if (run.stopped) {
      // Nor can one day that is held each time keep the other retries waiting.
      if (retry && !unasked)
        retries.push(...retries.splice(retries.indexOf(retry), 1));
      s.blockedUntil =
        end + Math.max(c.retryMs, (run.stopped.retryAfterSeconds ?? 0) * 1000);
    } else {
      if (retry) retries.splice(retries.indexOf(retry), 1);
      const attempt = retry?.attempt ?? 0;
      if (run.retryOnly || (retry && run.more))
        retries.push({
          date,
          run: name,
          attempt: run.retryOnly ? attempt + 1 : 0,
          due:
            end +
            (run.retryOnly ? Math.min(86400000, c.retryMs * 2 ** attempt) : 0),
          ...(run.complete && { listed: true }),
        });
      if (list) {
        s.retries = dateRetries().concat(retries);
        if (!run.more) {
          s.listDone = true;
          s.prepared = s.expected;
        } else if (!run.retryOnly) result.again = true;
      } else if (!retry && (!run.more || run.retryOnly)) {
        if (!recent) s.cursor = day(date, -1);
        else if (date > recent.from) recent.to = day(date, -1);
        else {
          s.lastRecent = recent.through;
          delete s.recent;
        }
      }
      if (!list) {
        const held = s.holding;
        s.holding = holdBackfill(s) || undefined;
        // Not for each day that works: others may fail for good.
        if (held && run.complete && (!retry || !s.holding))
          retryUnlisted(s.retries!, end);
      }
      const open = !!(c.recent && s.recent) || !!history();
      const waiting = list ? retries : s.retries!;
      result.again ||= open || waiting.some((r) => r.due <= end);
      if (s.holding) s.error = HELD_BACKFILL;
      else if (!open && waiting.length)
        s.error = "Waiting to retry failed preparation";
    }
    ctx.set("status", s);
  }

  return r.object({
    name: "MiningWorker",
    options: publishTimeouts,
    handlers: {
      status: r.handlers.object.shared(async (ctx: r.ObjectSharedContext) =>
        ctx.get<WorkerStatus>("status"),
      ),
      advance: r.handlers.object.exclusive(
        { ingressPrivate: true },
        async (
          ctx: r.ObjectContext,
          { c, stage, turn = 0 }: { c: County; stage: Stage; turn?: number },
        ): Promise<void> => {
          const result: Completion = { name: c.county, stage, again: false };
          const prior = await ctx.get<Progress>("status");
          const s: Progress =
            prior && prior.group === c.dataGroup
              ? prior
              : { group: c.dataGroup };
          try {
            if (!c.enabled || !c.prepare) return;
            const now = await ctx.date.now();
            const attemptSignal = ctx.request?.()?.attemptCompletedSignal;
            if ((s.blockedUntil ?? 0) > now) return;
            delete s.blockedUntil;
            delete s.running;
            // Return control to the fleet on failure so reassignment or a disabled
            // county can stop retries, and never send raw CLI reports to Restate.
            const step = async <T>(fn: () => Promise<T>) => {
              ctx.set("status", { ...s, running: true });
              const output = await ctx.run(stage, async () => {
                try {
                  await deps.verify(c);
                  return await fn();
                } catch (e) {
                  if (attemptSignal?.aborted) throw e;
                  if (e instanceof Blocked)
                    throw new r.TerminalError("blocked: " + e.message);
                  console.warn(c.county, stage, String(e).slice(0, 300));
                  throw new r.TerminalError(stage + " failed");
                }
              });
              delete s.error;
              return output;
            };
            if (stage === "publish" && c.publish?.enabled) {
              s.armedAt ??= now;
              if (due(c.publish, s, now)) {
                const published = await step(() =>
                  runPublishLimited(async () => {
                    attemptSignal?.throwIfAborted();
                    return publishSnapshot(
                      deps.root,
                      c,
                      resolve,
                      async () => {
                        attemptSignal?.throwIfAborted();
                        await deps.verify(c);
                      },
                      deps.atlas,
                      undefined,
                      {
                        ...(await deps.publicationStorage?.()),
                        signal: attemptSignal,
                      },
                    );
                  }),
                );
                s.lastAttempt = now;
                if (published.outcome !== "dry-run")
                  s.published = published.records;
              }
              ctx.set("status", s);
            }
            if (stage === "transform" && c.prepare.transform) {
              const batch = await step(async () => {
                const { prepared, validated, more, failed } =
                  await transformBatch(
                    deps.root,
                    c,
                    resolve,
                    c.prepare!.batchSize ?? 10,
                    console.warn,
                  );
                return { prepared, validated, more, failed: failed.length };
              });
              if (batch.failed) s.error = recordFailures;
              s.prepared = batch.prepared;
              s.validated = batch.validated;
              result.again = batch.more;
              ctx.set("status", s);
            }
            if (stage === "prepare")
              await prepare(ctx, c, s, now, result, step);
          } catch (e) {
            if (!(e instanceof r.TerminalError)) throw e;
            s.error = e.message;
            if (stage === "publish" && e.message.startsWith("blocked:"))
              s.lastAttempt = await ctx.date.now();
            else s.blockedUntil = (await ctx.date.now()) + c.retryMs;
            ctx.set("status", s);
          } finally {
            // Start the next batch here rather than queueing behind the fleet.
            // Every tenth batch, read the fleet's last background checks and
            // hand back if the county was disabled, paused or changed.
            const check = deps.check;
            const next =
              result.again &&
              !!check &&
              ((turn + 1) % 10 !== 0 || (await check(ctx, c, stage))) &&
              !deps.updating?.();
            if (next)
              ctx.genericSend({
                service: "MiningWorker",
                method: "advance",
                key: ctx.key,
                parameter: { c, stage, turn: turn + 1 },
                inputSerde: r.serde.json,
              });
            else deps.done(ctx, result);
          }
        },
      ),
    },
  });
}
