// MortgagePublisher: one Restate object per county that publishes its
// Mortgage group to Atlas (see mortgage-publish.ts for the stage itself).
// The fleet's reconcile loop nudges it at most once a minute; it publishes
// when the county's schedule or finished backfill makes it due. Each phase is
// its own durable step, and per-loan progress is on disk, so a restart
// resumes the run. Its status feeds the heartbeat's transform, upload and
// publish stages.
import * as r from "@restatedev/restate-sdk";
import { join } from "node:path";
import { readFile, writeFile } from "node:fs/promises";
import type { Config, County } from "./config.ts";
import { countyFips } from "./fips.ts";
import { due } from "./publish-schedule.ts";
import { resolvePackage } from "./updates.ts";
import { loadHandler } from "./runner.ts";
import {
  buildLoans,
  cliUploader,
  elephantCli,
  finish,
  githubAtlas,
  loadMortgagePackage,
  lock,
  plan,
  publicPage,
  Blocked,
  type AtlasClient,
  type Cli,
  type Last,
  type Options,
  type Uploader,
} from "./mortgage-publish.ts";

export type Stage =
  | "idle"
  | "transform"
  | "assemble"
  | "published"
  | "dry-run"
  | "unchanged"
  | "empty"
  | "failed"
  | "blocked";
export type PublisherStatus = {
  armedAt?: number;
  lastAttempt?: number;
  backfillPublished?: string;
  reason?: "schedule" | "backfill" | "manual";
  stage: Stage;
  error?: string;
  // When the county first stopped publishing (failed or blocked), until a
  // run succeeds again.
  failingSince?: number;
  counts?: {
    documents: number; // archived documents with a PDF
    built: number; // loans packaged and validated (transform)
    failed: number;
    loans?: number; // loans in the county CAR
    uploaded?: number; // loans in the uploaded CAR
  };
  last?: Omit<Last, "keys">; // the last publish opened as an Atlas PR
  lastBuild?: { docSetHash: string; cid: string; loans: number; at: number };
};
export type PublishCounty = County & {
  publish: NonNullable<County["publish"]>;
};
export type Clients = {
  cli: Cli;
  uploader?: Uploader;
  atlas: Pick<AtlasClient, "page"> & Partial<Pick<AtlasClient, "propose">>;
};

// Real clients: elephant-cli, `elephant-cli upload` and GitHub. A dry run
// gets neither uploader nor pull requests; publishing without a GitHub token
// (ATLAS_GITHUB_TOKEN) is refused.
export function defaultClients(c: PublishCounty, work: string): Clients {
  const cli = elephantCli(c.publish.elephantCli);
  if (c.publish.dryRun)
    return { cli, atlas: { page: (repo, path) => publicPage(repo, path) } };
  const token = process.env.ATLAS_GITHUB_TOKEN;
  if (!token) throw new Blocked("ATLAS_GITHUB_TOKEN is not set");
  return {
    cli,
    uploader: cliUploader(cli, join(work, "out")),
    atlas: githubAtlas(token),
  };
}

// What the stage needs for a county, outside Restate too (publish-cli.ts).
export async function setup(
  c: PublishCounty,
  store: Options["store"],
  root: string,
  updates?: Config["updates"],
  clients: (c: PublishCounty, work: string) => Clients = defaultClients,
) {
  const fips = countyFips(c.county, c);
  if (!fips) throw new Blocked("No FIPS code for " + c.county);
  const work = join(root, c.county);
  const source =
    c.publish.package ??
    (updates ? await resolvePackage(updates, "mortgage") : undefined);
  if (!source)
    throw new Blocked(
      "No mortgage package: set publish.package or install a county-scripts release with mortgage.zip",
    );
  const mortgage = await loadMortgagePackage(source, work);
  // The county's parcel rule, from its own signed handler, when it has one.
  const countySource =
    (updates ? await resolvePackage(updates, c.county) : undefined) ?? c;
  const handler = (await loadHandler({ ...c, ...countySource }).catch(
    () => null,
  )) as {
    parcelIdentifier?: (printed: string) => string | null;
  } | null;
  const parcelRule = handler?.parcelIdentifier?.bind(handler);
  const made = clients(c, work);
  const o: Options = {
    state: c.state,
    county: c.county,
    fips,
    work,
    store,
    mortgage,
    cli: made.cli,
    parcelRule,
    concurrency: c.publish.concurrency,
    timeoutMs: c.publish.timeoutMs,
  };
  return { o, clients: made, work };
}

const retry = { maxRetryAttempts: 3, initialRetryInterval: { seconds: 30 } };

export function mortgagePublisher(deps: {
  store: Options["store"];
  root: string; // data/publish
  load: () => Promise<Config>;
  clients?: (c: PublishCounty, work: string) => Clients;
  done?: (ctx: r.ObjectContext, county: string) => void;
  chunk?: number; // loans per durable step
}) {
  async function stage(
    ctx: r.ObjectContext,
    c: PublishCounty,
    s: PublisherStatus,
    reason: NonNullable<PublisherStatus["reason"]>,
    backfill?: string,
  ) {
    const now = await ctx.date.now();
    Object.assign(s, { lastAttempt: now, reason, stage: "transform" });
    delete s.error;
    ctx.set("status", s);
    const updates = await ctx.run("updates", async () => {
      try {
        return (await deps.load()).updates ?? null;
      } catch {
        return null;
      }
    });
    // Each step sets the stage up again: closures cannot cross a journal.
    const ready = () =>
      setup(c, deps.store, deps.root, updates ?? undefined, deps.clients);
    const step = <T>(name: string, fn: () => Promise<T>) =>
      ctx.run(
        name,
        async () => {
          try {
            return await fn();
          } catch (e) {
            if (e instanceof Blocked)
              throw new r.TerminalError("blocked: " + e.message);
            throw e;
          }
        },
        retry,
      );
    try {
      const planned = await step("plan", async () => {
        const { o } = await ready();
        const release = await lock(o.work);
        try {
          return await plan(o);
        } finally {
          await release();
        }
      });
      s.counts = {
        documents: planned.documents,
        built: 0,
        failed: 0,
      };
      if (
        s.lastBuild?.docSetHash === planned.docSetHash &&
        (c.publish.dryRun || s.last?.cid === s.lastBuild.cid)
      ) {
        Object.assign(s.counts, {
          built: s.lastBuild.loans,
          loans: s.lastBuild.loans,
          uploaded: s.last?.cid === s.lastBuild.cid ? s.lastBuild.loans : 0,
        });
        return succeed(s, "unchanged", backfill);
      }
      for (let i = 0; ; i++) {
        const built = await step("build:" + i, async () => {
          const { o } = await ready();
          const release = await lock(o.work);
          try {
            return await buildLoans(o, deps.chunk ?? 10);
          } finally {
            await release();
          }
        });
        Object.assign(s.counts, { built: built.ok, failed: built.failed });
        ctx.set("status", s);
        if (!built.pending) break;
      }
      s.stage = "assemble";
      ctx.set("status", s);
      const result = await step("finish", async () => {
        const { o, clients, work } = await ready();
        const release = await lock(o.work);
        try {
          const last = s.last
            ? {
                ...s.last,
                keys: await readFile(join(work, "last.json"), "utf8")
                  .then((t) => (JSON.parse(t) as Last).keys)
                  .catch(() => undefined),
              }
            : undefined;
          const done = await finish({
            ...o,
            ...clients,
            repo: c.publish.atlasRepo,
            dryRun: c.publish.dryRun,
            allowReplace: c.publish.allowReplace,
            last,
          });
          if (done.outcome === "published") {
            const record: Last = {
              at: Date.now(),
              cid: done.cid!,
              loans: done.loans!,
              docSetHash: planned.docSetHash,
              keys: done.keys!,
              pr: done.pr,
            };
            await writeFile(join(work, "last.json"), JSON.stringify(record));
          }
          // Journal only what the status needs, never the loan list.
          return {
            outcome: done.outcome,
            cid: done.cid,
            loans: done.loans,
            pr: done.pr,
          };
        } finally {
          await release();
        }
      });
      const at = await ctx.date.now();
      if (result.cid && result.loans !== undefined) {
        s.counts.loans = result.loans;
        s.lastBuild = {
          docSetHash: planned.docSetHash,
          cid: result.cid,
          loans: result.loans,
          at,
        };
      }
      if (result.outcome === "published" && s.lastBuild) {
        s.counts.uploaded = s.lastBuild.loans;
        s.last = {
          at,
          cid: s.lastBuild.cid,
          loans: s.lastBuild.loans,
          docSetHash: planned.docSetHash,
          pr: result.pr,
        };
      } else
        s.counts.uploaded =
          s.last?.cid === s.lastBuild?.cid ? s.counts.loans : 0;
      return succeed(s, result.outcome, backfill);
    } catch (e) {
      const message = e instanceof Error ? e.message : String(e);
      s.stage = message.startsWith("blocked: ") ? "blocked" : "failed";
      s.error = message.slice(0, 500);
      s.failingSince ??= await ctx.date.now();
      ctx.set("status", s);
      return s;
    }
  }
  function succeed(s: PublisherStatus, stage: Stage, backfill?: string) {
    s.stage = stage;
    delete s.failingSince;
    if (s.reason === "backfill" && backfill) s.backfillPublished = backfill;
    return s;
  }

  const publisher = r.object({
    name: "MortgagePublisher",
    options: {
      // OCR of a chunk of loans or the county hash can run for many minutes.
      inactivityTimeout: { minutes: 30 },
      abortTimeout: { hours: 2 },
    },
    handlers: {
      status: r.handlers.object.shared(
        async (ctx: r.ObjectSharedContext) =>
          (await ctx.get<PublisherStatus>("status")) ?? { stage: "idle" },
      ),
      // From the fleet: publish when due. `backfill` names a finished,
      // drained backfill pass.
      nudge: r.handlers.object.exclusive(
        { ingressPrivate: true },
        async (
          ctx: r.ObjectContext,
          { c, backfill }: { c: PublishCounty; backfill?: string },
        ): Promise<void> => {
          try {
            if (!c.publish?.enabled) return;
            const s = (await ctx.get<PublisherStatus>("status")) ?? {
              stage: "idle",
            };
            const now = await ctx.date.now();
            if (s.armedAt === undefined) {
              s.armedAt = now;
              ctx.set("status", s);
            }
            const why = due(c.publish, s, now, backfill);
            if (!why) return;
            ctx.set("status", await stage(ctx, c, s, why, backfill));
          } finally {
            deps.done?.(ctx, ctx.key);
          }
        },
      ),
      // Publish now, from the ingress (an operator). `dryRun: true` builds
      // without uploading even when the county is configured to publish.
      run: r.handlers.object.exclusive(
        async (
          ctx: r.ObjectContext,
          request: { dryRun?: boolean } | null,
        ): Promise<PublisherStatus> => {
          const cfg = await ctx.run("read-config", async () => {
            const loaded = await deps.load();
            const c = loaded.counties[ctx.key];
            return c?.publish?.enabled && c.owner === loaded.nodeId
              ? { ...c, county: ctx.key }
              : null;
          });
          if (!cfg)
            throw new r.TerminalError(
              "Publishing is not enabled for " + ctx.key + " on this node",
            );
          const c = cfg as PublishCounty;
          if (request?.dryRun) c.publish = { ...c.publish, dryRun: true };
          const s = (await ctx.get<PublisherStatus>("status")) ?? {
            stage: "idle",
          };
          s.armedAt ??= await ctx.date.now();
          const result = await stage(ctx, c, s, "manual");
          ctx.set("status", result);
          return result;
        },
      ),
    },
  });
  return publisher;
}
