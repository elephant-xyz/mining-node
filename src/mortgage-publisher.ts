import { publicationStorage } from "./build-space.ts";
// MortgagePublisher: one Restate object per county that publishes its
// Mortgage group to Atlas (see mortgage-publish.ts for the stage itself).
// The fleet's reconcile loop nudges it at most once a minute; it publishes
// when the county's schedule or finished backfill makes it due. Each phase is
// its own durable step, and per-loan progress is on disk, so a restart
// resumes the run. Its status feeds the heartbeat's transform, upload and
// publish stages.
import * as r from "@restatedev/restate-sdk";
import { join } from "node:path";
import type { Config, County, LegacyCounty } from "./config.ts";
import { ensureElephantCli, type CliRelease } from "./elephant-cli.ts";
import { countyFips } from "./fips.ts";
import { due } from "./publish-schedule.ts";
import { resolvePackage } from "./updates.ts";
import { loadHandler } from "./runner.ts";
import type { LimitUpload } from "./upload-lanes.ts";
import {
  buildLoans,
  elephantCli,
  finish,
  githubAtlas,
  loadMortgagePackage,
  groupKey,
  lock,
  plan,
  publicPage,
  readLast,
  writeJson,
  Blocked,
  publishTimeouts,
  type AtlasClient,
  type Cli,
  type Last,
  type Options,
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
  cliVersion?: string;
  error?: string;
  // When the county first stopped publishing (failed or blocked), until a
  // run succeeds again.
  failingSince?: number;
  counts?: {
    documents: number; // archived documents with a PDF
    built: number; // loans transformed and validated (transform)
    failed: number;
    loans?: number; // loans in the county CAR
    uploaded?: number; // loans in the uploaded CAR
  };
  last?: Omit<Last, "keys" | "cids">; // the last publish opened as an Atlas PR
  lastBuild?: { docSetHash: string; cid: string; loans: number; at: number };
};
export type PublishCounty = LegacyCounty & {
  publish: NonNullable<County["publish"]>;
};
export type Clients = { cli: Cli; atlas: AtlasClient };

// Real clients: elephant-cli and GitHub. A dry run opens no pull requests;
// publishing without a GitHub token (ATLAS_GITHUB_TOKEN) is refused.
function defaultClients(c: PublishCounty, release: CliRelease): Clients {
  const cli = elephantCli(release.binary);
  if (c.publish.dryRun)
    return { cli, atlas: { page: (repo, path) => publicPage(repo, path) } };
  const token = process.env.ATLAS_GITHUB_TOKEN;
  if (!token) throw new Blocked("ATLAS_GITHUB_TOKEN is not set");
  return { cli, atlas: githubAtlas(token, fetch, c.publish.verificationId) };
}

// What the stage needs for a county, outside Restate too (publish-cli.ts).
export async function setup(
  c: PublishCounty,
  store: Options["store"],
  root: string,
  release: CliRelease,
  updates?: Config["updates"],
  clients: typeof defaultClients = defaultClients,
) {
  const fips = countyFips(c.county, c);
  if (!fips) throw new Blocked("No FIPS code for " + c.county);
  const work = join(root, c.county);
  const source =
    c.publish.package ??
    (updates
      ? await resolvePackage(updates, groupKey(c.dataGroup))
      : undefined);
  if (!source)
    throw new Blocked(
      `No ${groupKey(c.dataGroup)} package: set publish.package or install a county-scripts release with ${groupKey(c.dataGroup)}.zip`,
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
  const made = clients(c, release);
  const o: Options = {
    state: c.state,
    county: c.county,
    fips,
    dataGroup: c.dataGroup,
    work,
    store,
    mortgage,
    cli: made.cli,
    cliSha256: release.sha256,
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
  clients?: typeof defaultClients;
  resolveCli?: typeof ensureElephantCli;
  limitPublish?: <T>(fn: () => Promise<T>) => Promise<T>;
  limitUpload?: LimitUpload;
  done?: (ctx: r.ObjectContext, county: string) => void;
}) {
  const runPublishLimited = <T>(fn: () => Promise<T>): Promise<T> =>
    deps.limitPublish ? deps.limitPublish(fn) : fn();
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
    delete s.cliVersion;
    ctx.set("status", s);
    const updates = await ctx.run(
      "updates",
      async () => (await deps.load()).updates ?? null,
    );
    // Journal the verified version and immutable path once. A retry or a
    // concurrent upgrade must not switch CLI versions between steps.
    let pin: CliRelease;
    const attemptSignal = ctx.request?.()?.attemptCompletedSignal;
    // Each step sets the stage up again (closures cannot cross a journal) and
    // holds the county's work directory.
    const step = <T>(
      name: string,
      fn: (ready: Awaited<ReturnType<typeof setup>>) => Promise<T>,
      limited = false,
    ) =>
      ctx.run(
        name,
        async () => {
          const exec = async () => {
            if (limited) attemptSignal?.throwIfAborted();
            const ready = await setup(
              c,
              deps.store,
              deps.root,
              pin,
              updates ?? undefined,
              deps.clients,
            );
            const release = await lock(ready.work);
            try {
              return await fn(ready);
            } finally {
              await release();
            }
          };
          try {
            return await (limited ? runPublishLimited(exec) : exec());
          } catch (e) {
            if (e instanceof Blocked)
              throw new r.TerminalError("blocked: " + e.message);
            throw e;
          }
        },
        retry,
      );
    try {
      pin = await ctx.run(
        "elephant-cli",
        async () => {
          if (
            !deps.clients &&
            !c.publish.dryRun &&
            !process.env.ATLAS_GITHUB_TOKEN
          )
            throw new r.TerminalError("blocked: ATLAS_GITHUB_TOKEN is not set");
          return (deps.resolveCli ?? ensureElephantCli)(deps.root);
        },
        retry,
      );
      s.cliVersion = pin.version;
      ctx.set("status", s);
      const planned = await step("plan", ({ o }) => plan(o));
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
        const built = await step(
          "build:" + i,
          ({ o }) => buildLoans(o, 10),
          true,
        );
        Object.assign(s.counts, { built: built.ok, failed: built.failed });
        ctx.set("status", s);
        if (!built.pending) break;
      }
      s.stage = "assemble";
      ctx.set("status", s);
      const result = await step(
        "finish",
        async ({ o, clients, work }) => {
          // The block as it is now: a run can outlast a switch to a dry run or off.
          const load = async () => {
            const cfg = await deps.load();
            const current = cfg.counties[c.county];
            const now = !current?.prepare ? current?.publish : undefined;
            if (!now?.enabled) throw new Blocked("publishing was turned off");
            return { cfg, now };
          };
          const { cfg, now } = await load();
          const saved = await readLast(work);
          const last = s.last
            ? { ...s.last, keys: saved?.keys, cids: saved?.cids }
            : undefined;
          const done = await finish({
            ...publicationStorage(cfg.garbageCollection),
            limitUpload: deps.limitUpload,
            signal: attemptSignal,
            beforeUpload: async () => {
              attemptSignal?.throwIfAborted();
              // The clients and the repository are those of the assignment.
              if (
                JSON.stringify((await load()).now) !== JSON.stringify(c.publish)
              )
                throw new Blocked("the publish settings changed");
            },
            ...o,
            ...clients,
            repo: c.publish.atlasRepo,
            dryRun: c.publish.dryRun || now.dryRun,
            allowReplace: now.allowReplace,
            last,
          });
          if (done.outcome === "published") {
            const record: Last = {
              at: Date.now(),
              cid: done.cid!,
              loans: done.loans!,
              keys: done.keys!,
              cids: [...(last?.cids ?? []), done.cid!],
              pr: done.pr,
            };
            await writeJson(join(work, "last.json"), record);
          }
          // Journal only what the status needs, never the loan list.
          return {
            outcome: done.outcome,
            cid: done.cid,
            loans: done.loans,
            pr: done.pr,
          };
        },
        true,
      );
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
    // Any published build covers a finished backfill; a dry run or an empty
    // build leaves it due for the first real publish.
    if (backfill && stage !== "empty" && s.last?.cid === s.lastBuild?.cid)
      s.backfillPublished = backfill;
    return s;
  }

  const publisher = r.object({
    name: "MortgagePublisher",
    options: publishTimeouts,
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
            if (c.prepare || !c.publish?.enabled) return;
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
            return c?.publish?.enabled &&
              !c.prepare &&
              c.owner === loaded.nodeId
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
