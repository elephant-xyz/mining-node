import { publicationStorage } from "./build-space.ts";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { rejected } from "./platform.ts";
import * as r from "@restatedev/restate-sdk";
import {
  createArchive,
  pageCheckpoint,
  pathForStat,
  type Row,
} from "./archive.ts";
import { createArtifactStore } from "./artifact-store.ts";
import { recordRedo } from "./record-redo.ts";
import { createRunner } from "./runner.ts";
import {
  garbageCollectionConfig,
  settingsOf,
  isSharedInputCounty,
  resolveSourceConfig,
  resolveSourceProxy,
  type Config,
  type County,
  type PacingPolicy,
  type RawConfig,
  type SharedInputCountyConfig,
} from "./config.ts";
import {
  cliConfigAutoEnabled,
  type CliConfigsWatcher,
} from "./cli-configs-watch.ts";
import {
  fingerprintVerificationSubset,
  isTransientPlanError,
  pinnedCli,
  planCounty,
  planFingerprint,
  sourceWorkerKey,
  validatePlannedCounty,
  type CountyPlan,
  type PinnedCountyPlan,
} from "./county-plan.ts";
import {
  buildLegacyMigrationCandidate,
  commitLegacyDbMigration,
  groupEligibleLegacyCounties,
  legacyEntriesDigest,
  pendingMortgageDocs,
  pendingPrepareTransforms,
  type LegacyMigrationCandidate,
  type LegacySourceSnapshot,
} from "./legacy-migration.ts";
import type { Settings } from "./settings.ts";
import { configSwitcher, neverAdopted } from "./config-change.ts";
import { countyDatabase } from "./county-migration.ts";
import { canonicalCounty } from "./fips.ts";
import { ledger, type Lane, type Outcome } from "./ledger.ts";
import { planBatch } from "./batch.ts";
import { day, schedule, type Window } from "./schedule.ts";
import { cachedSlice, discover, type Slice } from "./discovery.ts";
import {
  all,
  requestGate,
  sitePacer,
  providerPacer,
  type SiteState,
  type PacingTarget,
} from "./pacer.ts";
import {
  nodeUpdater,
  platformCheckId,
  platformFeed,
  resolvePackage,
  runningVersion,
} from "./updates.ts";
import {
  continues,
  miningWorker,
  type Completion,
  type FleetStatus,
} from "./mining-worker.ts";
import { mortgagePublisher, type PublishCounty } from "./mortgage-publisher.ts";
import { sharedCli } from "./prepare-cli.ts";
import type { ResolveCli } from "./publish-run.ts";
import type { Gate } from "./runner.ts";
import { fetchRecord, type SharedCounty } from "./fetch-record.ts";
import { sourceWorker, type SourceCompletion } from "./source-worker.ts";
import {
  datasetTracker,
  datasetTrackerKey,
  inputArchive,
} from "./input-state.ts";
import { inputCleanup } from "./input-cleanup.ts";
import {
  datasetAssembler,
  type AssemblyRunInput,
} from "./dataset-assembler.ts";
import { errText, transformWorker } from "./dataset-dispatch.ts";
import { publicationHandoff } from "./publication-handoff.ts";
import {
  nextRecords,
  recordFeeder,
  recordWorkflow,
} from "./record-workflow.ts";
import { countyDbs, countyMigrated } from "./county-db.ts";
import type { AtlasClient } from "./mortgage-publish.ts";
import {
  ownerKey,
  ownerMarker,
  sharedPublisher,
  sharedPublisherKey,
  type SharedPublishCompletion,
} from "./shared-publisher.ts";
import type { DiskProbe } from "./disk-pressure.ts";
import {
  garbageCollector,
  type CollectGarbageFn,
} from "./garbage-collector.ts";

type Progress = {
  blockedUntil?: number;
  gaps: number;
  cursor?: string;
  recent?: Window;
  lastRecent?: string;
  recentThrough?: string;
  lastSearch?: string;
  lastCommit?: number;
  lastIndex?: string;
  preferHistory?: boolean;
  unverified: number;
};
type Gap = { slice: Slice; attempt: number; reasons: string[]; due: number };
export type ServiceOptions = {
  root?: string;
  /** Restate's admin address, for the one-time county migration. */
  admin?: string;
  resolve?: ResolveCli;
  gate?: (target: PacingTarget, verify: () => Promise<void>) => Gate;
  atlas?: AtlasClient;
  diskProbe?: DiskProbe;
  collectGarbage?: CollectGarbageFn;
  cliConfigsWatcher?: CliConfigsWatcher;
  rawConfig?: () => RawConfig;
  migrateLegacySettings?: Settings["migrateLegacy"];
};

export const workRoot = (options?: ServiceOptions) => options?.root ?? "data";

export function services(
  initial: Config,
  ingress: string,
  load: () => Promise<Config>,
  options?: ServiceOptions,
) {
  const root = workRoot(options);
  const archive = createArchive(initial.storage);
  const artifacts = createArtifactStore(initial.storage);
  const databases = countyDbs(root);
  const pageRoot = join(initial.storage.root, ".pages");
  const runners = [createRunner()];
  const pacer = sitePacer(load);
  const gc = garbageCollector({
    nodeId: initial.nodeId,
    archiveRoot: initial.storage.root,
    workRoot: root,
    load,
    probe: options?.diskProbe,
    collect: options?.collectGarbage,
  });
  const resolveSharedCli = sharedCli(root, options?.resolve);
  const cliConfigs = options?.cliConfigsWatcher;
  const switchConfig = configSwitcher(root);
  const ownerCache = new Map<string, { version: string; bytes: Buffer }>();
  async function readOwner(countyName: string) {
    const { path, stat } = await pathForStat(
      initial.storage.root,
      ownerKey(countyName),
    );
    if (!stat) return null;
    const version = `${stat.dev}:${stat.ino}:${stat.size}:${stat.mtimeNs}:${stat.ctimeNs}`;
    const cached = ownerCache.get(countyName);
    if (cached?.version === version) return cached.bytes;
    const bytes = await readFile(path);
    ownerCache.set(countyName, { version, bytes });
    return bytes;
  }
  async function verify(c: County, sourceId?: string, sourceProxy?: string) {
    const cfg = await load();
    const current = cfg.counties[c.county];
    if (
      !current?.enabled ||
      cfg.nodeId !== initial.nodeId ||
      JSON.stringify(cfg.storage) !== JSON.stringify(initial.storage) ||
      JSON.stringify({
        ...current,
        county: c.county,
        sha256: c.sha256,
        packagePath: c.packagePath,
      }) !== JSON.stringify(c) ||
      // Only shared pipelines bind work to a durable generation and subset.
      (isSharedInputCounty(current) &&
        !(await readOwner(c.county))?.equals(ownerMarker(current)))
    )
      throw Error("Assignment changed");
    if (sourceId !== undefined && isSharedInputCounty(current)) {
      const expectedProxy = resolveSourceProxy(
        cfg,
        resolveSourceConfig(current, sourceId),
      );
      if (expectedProxy !== sourceProxy) throw Error("Assignment changed");
    }
  }
  const starts = new Map<string, Promise<number>>();
  let onHold = false;
  const gate = (c: County) => requestGate(ingress, c, () => verify(c), starts);
  const sourceGate = (target: PacingTarget, check: () => Promise<void>) =>
    options?.gate
      ? options.gate(target, check)
      : requestGate(ingress, target, check, starts);
  async function download(c: County, row: Row, slot: number): Promise<Outcome> {
    if (isSharedInputCounty(c))
      throw Error(c.county + " uses dataGroups, not legacy document downloads");
    const access = gate(c);
    try {
      const t = Date.now();
      const runner = (runners[slot] ??= createRunner());
      const checkpoint =
        c.browser?.engine === "camoucat"
          ? pageCheckpoint(pageRoot, row, c.generation)
          : undefined;
      const doc = await runner.fetch(c, row, access, checkpoint?.page);
      if (access.blocked) return "blocked";
      if (doc.kind !== "ok") return doc.kind;
      await verify(c);
      await archive.save(
        row,
        doc.parts,
        doc.sourceUrl,
        (Date.now() - t) / 1000,
        doc.expectedParts,
      );
      await checkpoint?.complete();
      return "stored";
    } catch {
      return access.blocked ? "blocked" : "transient";
    }
  }
  // Browser profiles and disclaimer sessions stay exclusive. Bound each turn
  // to two waves so a drain or a recent search need not wait for 64 PDFs.
  function width(c: County) {
    return c.browserPath ||
      c.browser?.engine === "camoucat" ||
      c.requiresDisclaimer
      ? 1
      : c.pacing.concurrency;
  }
  const windowSize = (c: County) => (width(c) === 1 ? 1 : 2 * width(c));
  const worker = r.service({
    name: "DocumentWorker",
    options: { ingressPrivate: true },
    handlers: {
      fetch: async (
        ctx: r.Context,
        {
          c,
          rows,
          archiveOnly,
        }: { c: County; rows: Row[]; archiveOnly: boolean },
      ) => {
        const has = async (row: Row) => {
          const hit = await archive.present(row);
          // Publication can succeed just before the worker exits.
          if (hit && c.browser?.engine === "camoucat")
            await pageCheckpoint(pageRoot, row, c.generation).complete();
          return hit;
        };
        const plan = await ctx.run("inventory", () =>
          planBatch(rows, has, archiveOnly ? 0 : windowSize(c)),
        );
        const outcomes: Outcome[] = [];
        const active = new Map<
          number,
          r.RestatePromise<{
            slot: number;
            index: number;
            result: Outcome;
          }>
        >();
        let next = 0;
        let paused = false;
        function fill(slot: number) {
          while (next < plan.length && !paused) {
            const index = next++;
            const task = plan[index];
            if (task !== "fetch") {
              outcomes[index] = task;
              continue;
            }
            active.set(
              slot,
              ctx.run("download:" + index, async () => {
                const row = rows[index];
                // On replay, a previous attempt may already have saved the PDF.
                const [action] = await planBatch([row], has);
                const result =
                  action === "fetch" ? await download(c, row, slot) : action;
                return { slot, index, result };
              }),
            );
            return;
          }
        }
        for (let slot = 0; slot < width(c); slot++) fill(slot);
        while (active.size) {
          const { slot, index, result } = await r.RestatePromise.race([
            ...active.values(),
          ]);
          active.delete(slot);
          outcomes[index] = result;
          if (result === "blocked") paused = true;
          fill(slot);
        }
        return outcomes;
      },
    },
  });
  const discovery = discover(archive, runners[0], gate, verify);
  const county = r.object({
    name: "HarvestCounty",
    handlers: {
      status: r.handlers.object.shared(async (ctx: r.ObjectSharedContext) =>
        ctx.get<Progress>("progress"),
      ),
      // Where a backfill pass has reached (its last day still to mine).
      cursor: r.handlers.object.shared(
        async (ctx: r.ObjectSharedContext, pass: string) =>
          ctx.get<string>("history:" + pass),
      ),
      gaps: r.handlers.object.shared(
        async (ctx: r.ObjectSharedContext) =>
          (await ctx.get<Gap[]>("gaps")) ?? [],
      ),
      advance: r.handlers.object.exclusive(
        { ingressPrivate: true },
        async (
          ctx: r.ObjectContext,
          { c, cooldown }: { c: County; cooldown?: number },
        ): Promise<void> => {
          let again = false;
          try {
            const progress = (await ctx.get<Progress>("progress")) ?? {
              gaps: 0,
              unverified: 0,
            };
            let year: string | undefined;
            const now = await ctx.date.now();
            if (progress.blockedUntil && progress.blockedUntil > now) return;
            delete progress.blockedUntil;
            if (
              !(await ctx.run("check-owner", () =>
                verify(c).then(
                  () => true,
                  () => false,
                ),
              ))
            )
              return;
            const queue = ctx.objectClient(ledger, ctx.key);
            const gaps = (await ctx.get<Gap[]>("gaps")) ?? [];
            const pass = "history:" + c.backfill?.pass;
            progress.cursor =
              (await ctx.get<string>(pass)) ?? c.backfill?.startFrom;
            if (c.recent && !progress.recent)
              progress.recent =
                schedule(c.recent, now, progress.lastRecent) ?? undefined;
            async function attempt(lane: Lane) {
              const batch = await queue.next({ lane, limit: windowSize(c) });
              if (!batch) return false;
              const { head, rows } = batch;
              const outcomes = await ctx
                .serviceClient(worker)
                .fetch({ c, rows, archiveOnly: !!cooldown });
              if (!outcomes.length) {
                progress.blockedUntil = cooldown;
                return true;
              }
              year = rows[0].recordDate.slice(0, 4);
              await queue.finish({ lane, head, outcomes, retryMs: c.retryMs });
              if (outcomes.includes("blocked"))
                progress.blockedUntil = (await ctx.date.now()) + c.retryMs;
              if (outcomes.includes("stored"))
                progress.lastCommit = await ctx.date.now();
              return true;
            }
            async function search(lane: Lane, slice: Slice, attempt = 0) {
              if (cooldown && !slice.index) {
                progress.blockedUntil = cooldown;
                return;
              }
              year = slice.date.slice(0, 4);
              const id = c.county + "-" + ctx.rand.uuidv4();
              const result = await ctx
                .workflowClient(discovery, id)
                .run({ c, slice, lane });
              if (result.blocked) {
                progress.blockedUntil = (await ctx.date.now()) + c.retryMs;
                return;
              }
              if (result.gaps.length) {
                gaps.push({
                  slice,
                  attempt: attempt + 1,
                  reasons: result.gaps,
                  due: now + Math.min(86400000, c.retryMs * 2 ** attempt),
                });
              } else {
                progress.lastSearch = slice.date;
                if (!result.verified) progress.unverified++;
              }
              progress.gaps = gaps.length;
              ctx.set("gaps", gaps);
            }
            async function recent() {
              if (await attempt("recent")) return true;
              const range = progress.recent;
              if (!c.recent || !range) return false;
              await search("recent", { date: range.to });
              if (progress.blockedUntil) return true;
              if (range.to === range.from) {
                progress.lastRecent = progress.recentThrough ?? range.to;
                delete progress.recentThrough;
                delete progress.recent;
              } else {
                progress.recentThrough ??= range.to;
                range.to = day(range.to, -1);
              }
              return true;
            }
            async function recovery() {
              const pos = gaps.findIndex((g) => g.due <= now);
              if (pos === -1) return attempt("recovery");
              const [gap] = gaps.splice(pos, 1);
              await search("recovery", gap.slice, gap.attempt);
              return true;
            }
            async function history() {
              if (await attempt("history")) return true;
              const date = progress.cursor;
              const backfill = c.backfill;
              if (!date || !backfill || date < backfill.through) return false;
              if (backfill.importIndex) {
                const prefix = backfill.importIndex;
                const last = await ctx.get<string>(pass + ":last");
                const index = await ctx.run("next-index", async () => {
                  let next: string | null = null;
                  for await (const key of archive.list(prefix)) {
                    if (
                      key.endsWith(".jsonl") &&
                      (!last || key < last) &&
                      (!next || key > next)
                    )
                      next = key;
                  }
                  return next;
                });
                if (index) {
                  await search("history", {
                    date,
                    index,
                    from: backfill.through,
                  });
                  ctx.set(pass + ":last", index);
                  progress.lastIndex = index;
                  return true;
                }
                if (!last) throw new r.TerminalError("No matching indexes");
                progress.cursor = day(backfill.through, -1);
              } else {
                const prefix = backfill.cachedIndex;
                const slice: Slice = prefix
                  ? await ctx.run("cached-index", () =>
                      cachedSlice(archive, prefix, date, backfill.through),
                    )
                  : { date };
                await search("history", slice);
                if (progress.blockedUntil) return true;
                if (slice.index) progress.lastIndex = slice.index;
                progress.cursor = day(slice.from ?? date, -1);
              }
              ctx.set(pass, progress.cursor);
              return true;
            }
            if (!(await recent())) {
              const order = progress.preferHistory
                ? [history, recovery]
                : [recovery, history];
              if (!(await order[0]()) && !(await order[1]())) return;
              progress.preferHistory = !progress.preferHistory;
            }
            ctx.set("progress", progress);
            if (!year) return;
            const counts = await queue.status();
            // Re-enter through the fleet so reassignment, upgrades and site holds
            // take effect between batches, even while draining long archives.
            again = !progress.blockedUntil;
            await ctx.run("progress", async () => {
              try {
                await verify(c);
                await archive.put(
                  "progress/" + c.county + "-" + year + ".json",
                  Buffer.from(
                    JSON.stringify({
                      ...progress,
                      counts,
                      stored: counts.stored,
                      owner: c.owner,
                      generation: c.generation,
                    }),
                  ),
                  true,
                );
              } catch {
                console.warn("Progress mirror failed for", c.county);
              }
            });
          } finally {
            ctx
              .objectSendClient(fleet, initial.nodeId)
              .done({ name: ctx.key, again });
          }
        },
      ),
    },
  });
  const publisher = mortgagePublisher({
    store: archive,
    root: join("data", "publish"),
    load,
    done: (ctx, name) =>
      ctx.objectSendClient(fleet, initial.nodeId).publishDone({ name }),
  });
  // Nudge each county's publisher at most once a minute while it is idle.
  // It decides whether its schedule or a finished backfill makes it due.
  async function nudgePublishers(ctx: r.ObjectContext, cfg: Config) {
    const now = await ctx.date.now();
    for (const [name, c] of Object.entries(cfg.counties)) {
      if (
        c.prepare ||
        isSharedInputCounty(c) ||
        !c.publish?.enabled ||
        c.owner !== cfg.nodeId
      )
        continue;
      const busy = await ctx.get<number>("publishing:" + name);
      // A run can take hours; a lost completion frees the county after a day.
      if (busy && now - busy < 86400000) continue;
      if (now - ((await ctx.get<number>("publishNudge:" + name)) ?? 0) < 60000)
        continue;
      let backfill: string | undefined;
      if (c.publish.onBackfillEnd && c.backfill) {
        const cursor = await ctx
          .objectClient(county, name)
          .cursor(c.backfill.pass);
        const counts = await ctx.objectClient(ledger, name).status();
        const queued = counts
          ? counts.recent + counts.history + counts.recovery + counts.delayed
          : 0;
        if (cursor && cursor < c.backfill.through && !queued)
          backfill = c.backfill.pass;
      }
      ctx.set("publishNudge:" + name, now);
      ctx.set("publishing:" + name, now);
      ctx.objectSendClient(publisher, name).nudge({
        c: { ...c, county: name } as PublishCounty,
        backfill,
      });
    }
  }
  const mining = miningWorker({
    publicationStorage: async () =>
      publicationStorage((await load()).garbageCollection),
    root,
    gate,
    verify,
    // The fleet's status is a shared read: it never waits behind a reconcile.
    check: async (ctx, c, stage) => {
      const status = (await ctx
        .objectClient(fleet, initial.nodeId)
        .status()) as FleetStatus | null;
      return continues(status, c, stage);
    },
    resolve: options?.resolve,
    done: (ctx, result) =>
      ctx.objectSendClient(fleet, initial.nodeId).miningDone(result),
  });
  const readPinnedPlan = (ctx: r.ObjectSharedContext, countyName: string) =>
    ctx.objectClient(fleet, initial.nodeId).pinnedPlan(countyName);
  const recordDeps = {
    root,
    artifacts,
    verify,
    resolve: resolveSharedCli,
    db: databases.get,
  };
  const recordRuns = recordWorkflow(recordDeps);
  const feeder = recordFeeder({ ...recordDeps, workflow: recordRuns });
  const feedRecords = (
    ctx: r.ObjectContext,
    msg: { c: SharedCounty; plan: CountyPlan },
  ) => ctx.objectSendClient(feeder, msg.plan.fips).run(msg);
  const transforms = transformWorker({
    root,
    db: databases.get,
    verify,
    dispatchRecords: feedRecords,
    nodeId: initial.nodeId,
    storage: initial.storage,
    archive,
    load,
    readPinnedPlan,
  });
  const redo = recordRedo({
    root,
    nodeId: initial.nodeId,
    storage: initial.storage,
    archive,
    load,
    countyDb: databases.get,
    readPinnedPlan,
  });
  const assembler = datasetAssembler({
    root,
    artifacts,
    countyDb: databases.get,
    verify,
    resolve: resolveSharedCli,
    feedRecords,
  });
  const dispatchAssembly = (ctx: r.ObjectContext, msg: AssemblyRunInput) =>
    ctx
      .objectSendClient(
        assembler,
        datasetTrackerKey(msg.plan.fips, msg.datasetId, msg.plan.configCommit),
      )
      .run(msg);
  const fetchDeps = {
    root,
    db: databases.get,
    artifacts,
    gate: sourceGate,
    verify,
    resolve: resolveSharedCli,
  };
  const sources = sourceWorker({
    ...fetchDeps,
    paused: async (ctx) => {
      const status = (await ctx
        .objectClient(fleet, initial.nodeId)
        .status()) as FleetStatus | null;
      if (status?.draining) return true;
      const gcStatus = await ctx
        .objectClient(gc.collector, initial.nodeId)
        .status();
      return gcStatus?.diskPressure?.level === "critical";
    },
    dispatchRecords: feedRecords,
    dispatchAssembly,
    onHold: () => onHold,
    nextTurn: (ctx, input) =>
      ctx.objectSendClient(sources, ctx.key).advance(input),
    done: (ctx, result) =>
      ctx.objectSendClient(fleet, initial.nodeId).sourceDone(result),
  });
  const sharedPub = sharedPublisher({
    root,
    nodeId: initial.nodeId,
    storage: initial.storage,
    archive,
    artifacts,
    countyDbs: databases,
    load,
    resolve: resolveSharedCli,
    readPinnedPlan,
    atlas: options?.atlas,
    done: (ctx, result) =>
      ctx.objectSendClient(fleet, initial.nodeId).sharedPublishDone(result),
  });
  // Batch the legacy fleet and each validated plan's actual source sites.
  // A county default may never itself be a pacing target.
  async function readPacers(
    ctx: r.ObjectContext,
    enabled: { site: string; pacing: PacingPolicy }[],
  ) {
    const sites = [...new Set(enabled.map((c) => c.site))];
    const providers = [
      ...new Set(enabled.flatMap((c) => c.pacing.group?.name ?? [])),
    ];
    const answers = await all<unknown>([
      ...sites.map((s) => ctx.objectClient(pacer, s).status()),
      ...providers.map((g) => ctx.objectClient(providerPacer, g).status()),
    ]);
    const siteState = new Map(
      sites.map((s, i) => [s, answers[i] as SiteState | null]),
    );
    const providerNext = new Map(
      providers.map((g, i) => [g, answers[sites.length + i] as number | null]),
    );
    return (
      { site, pacing }: { site: string; pacing: PacingPolicy },
      now: number,
    ) => {
      const state = siteState.get(site);
      const challenged =
        state?.challengedAt !== undefined &&
        state.challengedAt >= pacing.clearChallenge;
      const next = Math.max(
        state?.next ?? 0,
        pacing.group ? (providerNext.get(pacing.group.name) ?? 0) : 0,
      );
      return { challenged, cooldown: next - now > 15000 ? next : undefined };
    };
  }
  async function claimOwner(
    ctx: r.ObjectContext,
    name: string,
    c: SharedInputCountyConfig,
  ) {
    return ctx.run("claim-owner:" + name, async () => {
      try {
        const assigned = await archive.get(ownerKey(name));
        if (!assigned) await archive.put(ownerKey(name), ownerMarker(c));
        else if (!assigned.equals(ownerMarker(c))) return "owner mismatch";
        return null;
      } catch {
        return "assignment error";
      }
    });
  }
  const migration = countyDatabase({
    admin: options?.admin,
    root,
    storage: initial.storage,
    migrated: (ctx) => ctx.objectSendClient(fleet, initial.nodeId).reconcile(),
  });
  // A single queued pass observes all the completions ahead of it. It carries
  // an ID, because the poll, the commands and earlier releases queue passes too.
  const QUEUED_ID = "queued-id";
  async function queueReconcile(ctx: r.ObjectContext): Promise<void> {
    if (await ctx.get("queued")) return;
    const { id } = ctx.request();
    ctx.set("queued", true);
    ctx.set(QUEUED_ID, id);
    ctx
      .objectSendClient(fleet, ctx.key)
      .reconcile(r.rpc.sendOpts({ headers: { [QUEUED_ID]: id } }));
  }
  // Every pass clears "queued" first. A surplus one ends by setting it again for
  // the newer pass behind it, or each would bring on another. Not decided at the
  // start: a release has to be able to replay a pass that the other one began.
  async function keepQueued(ctx: r.ObjectContext): Promise<void> {
    const id = ctx.request().headers.get(QUEUED_ID);
    if (id && id !== (await ctx.get(QUEUED_ID))) ctx.set("queued", true);
  }
  const fleet = r.object({
    name: "HarvestFleet",
    handlers: {
      sourceDone: r.handlers.object.exclusive(
        { ingressPrivate: true },
        async (
          ctx: r.ObjectContext,
          { name, sourceId, again }: SourceCompletion,
        ): Promise<void> => {
          const workerKey = sourceWorkerKey(name, sourceId);
          ctx.clear("busy:cli:source:" + workerKey);
          if (again) {
            ctx.clear("after:source:" + workerKey);
            await queueReconcile(ctx);
          }
        },
      ),
      plan: r.handlers.object.shared(
        async (ctx: r.ObjectSharedContext, name: string) =>
          (await ctx.get<PinnedCountyPlan>("plan:" + name))?.plan ?? null,
      ),
      pinnedPlan: r.handlers.object.shared(
        async (ctx: r.ObjectSharedContext, name: string) =>
          // While the county's rows move to another plan, neither one fits.
          (await ctx.get("adopting:" + name))
            ? null
            : ((await ctx.get<PinnedCountyPlan>("plan:" + name)) ?? null),
      ),
      sharedPublishDone: r.handlers.object.exclusive(
        { ingressPrivate: true },
        async (
          ctx: r.ObjectContext,
          { pubKey, again }: SharedPublishCompletion,
        ): Promise<void> => {
          ctx.clear("busy:cli:publish:" + pubKey);
          if (again) {
            ctx.clear("after:publish:" + pubKey);
            await queueReconcile(ctx);
          }
        },
      ),
      miningDone: r.handlers.object.exclusive(
        { ingressPrivate: true },
        async (
          ctx: r.ObjectContext,
          { name, stage, again, fetched }: Completion,
        ): Promise<void> => {
          const key = name + "-" + stage;
          ctx.clear("busy:cli:" + key);
          const paused = await ctx.get<boolean>("legacyPause:" + name);
          if (again && (!paused || stage === "transform"))
            ctx.clear("after:" + key);
          if (fetched) ctx.clear("after:" + name + "-transform");
          if (again || fetched || paused) await queueReconcile(ctx);
        },
      ),
      publishDone: r.handlers.object.exclusive(
        { ingressPrivate: true },
        async (
          ctx: r.ObjectContext,
          { name }: { name: string },
        ): Promise<void> => {
          ctx.clear("publishing:" + name);
          if (await ctx.get<boolean>("legacyPause:" + name))
            await queueReconcile(ctx);
        },
      ),
      done: r.handlers.object.exclusive(
        { ingressPrivate: true },
        async (
          ctx: r.ObjectContext,
          { name, again }: { name: string; again: boolean },
        ): Promise<void> => {
          if (await ctx.get<boolean>("legacyPause:" + name)) {
            ctx.set("busy:" + name, "migrating");
            await queueReconcile(ctx);
            return;
          }
          ctx.clear("busy:" + name);
          if (again) await queueReconcile(ctx);
        },
      ),
      reconcile: async (ctx: r.ObjectContext): Promise<string | null> => {
        ctx.clear("queued");
        const cfg = await ctx.run("read-config", load);
        if (
          ctx.key !== initial.nodeId ||
          cfg.nodeId !== initial.nodeId ||
          JSON.stringify(initial.storage) !== JSON.stringify(cfg.storage)
        )
          throw new r.TerminalError(
            "Restart needed for storage or identity change",
          );
        const counties: Record<string, string> = {};
        const platform = platformFeed(cfg.platform);
        if (platform) {
          ctx.objectSendClient(nodeUpdater, cfg.nodeId).platform(platform);
          const stage = await ctx
            .objectClient(nodeUpdater, cfg.nodeId)
            .platformStatus();
          if (
            stage?.version &&
            stage.checkId === platformCheckId(platform) &&
            stage.version !== runningVersion
          ) {
            const version = stage.version;
            const allowed = await ctx.run(
              "check-rejected",
              async () => (await rejected(platform.directory)) !== version,
            );
            if (allowed) {
              const now = await ctx.date.now();
              let busy = false;
              for (const key of await ctx.stateKeys()) {
                if (!key.startsWith("busy:")) continue;
                if (
                  key.startsWith("busy:cli:") &&
                  ((await ctx.get<number>(key)) ?? 0) <= now
                )
                  ctx.clear(key);
                else if ((await ctx.get(key)) !== "migrating") busy = true;
              }
              onHold = true;
              ctx.set("status", {
                draining: true,
                version,
                checkedAt: await ctx.date.now(),
              });
              await keepQueued(ctx);
              return busy ? null : version;
            }
          }
        }
        if (cfg.updates)
          ctx.objectSendClient(nodeUpdater, cfg.nodeId).reconcile(cfg.updates);
        await nudgePublishers(ctx, cfg);
        const diskPaused = await ctx
          .objectClient(gc.collector, cfg.nodeId)
          .check(garbageCollectionConfig(cfg));
        onHold = diskPaused;
        const legacyState = await readPacers(
          ctx,
          Object.values(cfg.counties).filter(
            (c) => c.enabled && !isSharedInputCounty(c),
          ),
        );
        for (const [name, c] of Object.entries(cfg.counties)) {
          if (!c.enabled) {
            counties[name] = "disabled";
            continue;
          }
          if (isSharedInputCounty(c)) {
            const now = await ctx.date.now();
            let fingerprint: string;
            let canonical: ReturnType<typeof canonicalCounty>;
            try {
              canonical = canonicalCounty(name, c);
              fingerprint = planFingerprint(name, c);
            } catch (e) {
              counties[name] =
                "plan error: " + (e instanceof Error ? e.message : String(e));
              continue;
            }
            const currentSubset = fingerprintVerificationSubset(fingerprint);
            let scopeConflict = false;
            for (const key of await ctx.stateKeys()) {
              if (!key.startsWith("plan:")) continue;
              const pinned = await ctx.get<PinnedCountyPlan>(key);
              if (
                pinned &&
                (key === "plan:" + name ||
                  pinned.plan.fips === canonical.fips) &&
                fingerprintVerificationSubset(pinned.fingerprint) !==
                  currentSubset
              ) {
                scopeConflict = true;
                break;
              }
            }
            if (scopeConflict) {
              counties[name] =
                "config error: verification subset scope changed; use dedicated storage, state, Restate instance, and working directory";
              continue;
            }

            const { fips } = canonical;
            const migrated =
              !options?.admin ||
              (await ctx.run("migrated:" + name, async () => {
                try {
                  return countyMigrated(root, fips);
                } catch {
                  return false; // The migration reports what is wrong.
                }
              }));
            if (!migrated) {
              // Stopped workers never report back, so free their places.
              const held = ["busy:cli:", "after:"].flatMap((prefix) => [
                `${prefix}source:${name}~`,
                `${prefix}publish:${fips}~`,
              ]);
              for (const key of await ctx.stateKeys())
                if (held.some((prefix) => key.startsWith(prefix)))
                  ctx.clear(key);
              // After one whole pass of this version, so that a release which
              // fails its startup check is rolled back with nothing moved.
              // The release before leaves this version too, with "draining".
              const last = await ctx.get<{
                version?: string;
                draining?: boolean;
              }>("status");
              if (last?.version === runningVersion && !last.draining)
                ctx.objectSendClient(migration.definition, fips).migrate({
                  county: { state: c.state, ...canonical },
                  name,
                  requestedAt: now,
                });
              counties[name] = "migrating";
              continue;
            }

            const existing = await ctx.get<PinnedCountyPlan>("plan:" + name);
            // Set while the county's work moves to a new plan. Until that ends
            // neither plan may run, not even if the old settings come back.
            let adopting = await ctx.get<PinnedCountyPlan>("adopting:" + name);
            // The one-time migration copied the work of every older version too.
            if (
              !adopting &&
              existing?.fingerprint === fingerprint &&
              (await ctx.run("never-adopted:" + name, async () =>
                neverAdopted(databases, existing.plan.fips),
              ))
            ) {
              adopting = existing;
              ctx.set("adopting:" + name, adopting);
            }
            let plan: CountyPlan | null =
              !adopting && existing?.fingerprint === fingerprint
                ? existing.plan
                : null;

            if (!plan) {
              // Never mix revisions: wait until any busy source worker finishes before re-planning.
              const busyPrefix = "busy:cli:source:" + name + "~";
              let hasBusySource = false;
              for (const key of await ctx.stateKeys()) {
                if (!key.startsWith(busyPrefix)) continue;
                if (((await ctx.get<number>(key)) ?? 0) > now)
                  hasBusySource = true;
                else ctx.clear(key);
              }
              if (hasBusySource) {
                counties[name] = "draining";
                continue;
              }
              const failed = await ctx.get<{
                fingerprint: string;
                after: number;
                error: string;
              }>("planFailure:" + name);
              if (failed?.fingerprint === fingerprint && failed.after > now) {
                counties[name] = failed.error;
                continue;
              }
              const tryLater = (error: string) => {
                ctx.set("planFailure:" + name, {
                  fingerprint,
                  after: now + c.retryMs,
                  error,
                });
                counties[name] = error;
              };
              if (adopting?.fingerprint !== fingerprint) {
                const planned = await ctx.run("plan:" + name, async () => {
                  try {
                    const { cli } = await resolveSharedCli();
                    return {
                      ok: true as const,
                      plan: await planCounty(cli, name, c),
                    };
                  } catch (e) {
                    return {
                      ok: false as const,
                      error: e instanceof Error ? e.message : String(e),
                    };
                  }
                });
                if (!planned.ok) {
                  tryLater("plan error: " + planned.error.slice(0, 200));
                  continue;
                }
                adopting = { plan: planned.plan, fingerprint };
                ctx.set("adopting:" + name, adopting);
              }
              const next = adopting.plan;
              const switched = await ctx.run("switch:" + name, async () => {
                try {
                  return { done: await switchConfig(next, existing?.plan) };
                } catch (e) {
                  return { error: e instanceof Error ? e.message : String(e) };
                }
              });
              if (switched.error !== undefined) {
                tryLater("config error: " + switched.error.slice(0, 200));
                continue;
              }
              if (!switched.done) {
                counties[name] = "switching to the new configuration";
                continue;
              }
              plan = next;
              ctx.clear("adopting:" + name);
              ctx.set("plan:" + name, { plan, fingerprint });
              ctx.clear("planFailure:" + name);
              ctx.clear("after:dispatch:" + name);
              const afterPrefix = "after:source:" + name + "~";
              for (const key of await ctx.stateKeys())
                if (key.startsWith(afterPrefix)) ctx.clear(key);
              for (const group of Object.keys(plan.publications))
                ctx.clear(
                  "after:publish:" + sharedPublisherKey(plan.fips, group),
                );
            }

            const preflightError = await ctx.run(
              "validate:" + name,
              async () => {
                try {
                  await validatePlannedCounty(cfg, name, c, plan);
                  return null;
                } catch (e) {
                  return e instanceof Error ? e.message : String(e);
                }
              },
            );
            if (preflightError) {
              counties[name] = "config error: " + preflightError.slice(0, 200);
              continue;
            }

            const claimError = await claimOwner(ctx, name, c);
            if (claimError) {
              counties[name] = claimError;
              continue;
            }

            const sharedCounty = { ...c, county: name };
            const states: string[] = [];
            const targets = Object.keys(plan.sources).map((sourceId) =>
              resolveSourceConfig(c, sourceId),
            );
            const sourceState = await readPacers(ctx, targets);
            for (const resolved of targets) {
              const { sourceId } = resolved;
              const { challenged, cooldown } = sourceState(resolved, now);
              if (challenged) {
                states.push("challenge");
                continue;
              }
              if (cooldown) {
                states.push("cooldown");
                continue;
              }
              const workerKey = sourceWorkerKey(name, sourceId);
              if (
                ((await ctx.get<number>("busy:cli:source:" + workerKey)) ?? 0) >
                now
              ) {
                states.push("running");
                continue;
              }
              if (diskPaused) {
                states.push("disk-pressure");
                continue;
              }
              if (
                ((await ctx.get<number>("after:source:" + workerKey)) ?? 0) >
                now
              ) {
                states.push("assigned");
                continue;
              }
              const sourceProxy = resolveSourceProxy(cfg, resolved);
              ctx.set("busy:cli:source:" + workerKey, now + 86400000);
              ctx.set("after:source:" + workerKey, now + 60000);
              ctx.objectSendClient(sources, workerKey).advance({
                c: sharedCounty,
                plan,
                sourceId,
                ...(sourceProxy ? { sourceProxy } : {}),
              });
              states.push("assigned");
            }
            if (
              ((await ctx.get<number>("after:dispatch:" + name)) ?? 0) <= now
            ) {
              ctx.set("after:dispatch:" + name, now + 60000);
              for (const [datasetId, dataset] of Object.entries(
                plan.datasets,
              )) {
                const tKey = datasetTrackerKey(
                  plan.fips,
                  datasetId,
                  plan.configCommit,
                );
                if (dataset.assemble) {
                  const asmStatus = await ctx
                    .objectClient(assembler, tKey)
                    .status();
                  if (
                    asmStatus?.phase !== "done" &&
                    asmStatus?.phase !== "failed" &&
                    (asmStatus?.blockedUntil ?? 0) <= now
                  )
                    dispatchAssembly(ctx, { c: sharedCounty, plan, datasetId });
                }
              }
            }
            if (c.publish?.enabled) {
              for (const publicationGroup of Object.keys(plan.publications)) {
                const pubKey = sharedPublisherKey(plan.fips, publicationGroup);
                if (
                  ((await ctx.get<number>("busy:cli:publish:" + pubKey)) ?? 0) >
                    now ||
                  ((await ctx.get<number>("after:publish:" + pubKey)) ?? 0) >
                    now
                )
                  continue;
                ctx.set("busy:cli:publish:" + pubKey, now + 86400000);
                ctx.set("after:publish:" + pubKey, now + 60000);
                ctx.objectSendClient(sharedPub, pubKey).nudge({
                  expectedOwner: c.owner,
                  expectedGeneration: c.generation,
                  expectedConfigCommit: plan.configCommit,
                  fromFleet: true,
                });
              }
            }
            counties[name] = [
              "assigned",
              "running",
              "disk-pressure",
              "cooldown",
              "challenge",
            ].find((s) => states.includes(s))!;
            continue;
          }
          const { challenged, cooldown } = legacyState(c, await ctx.date.now());
          if (challenged && !c.prepare) {
            counties[name] = "challenge";
            continue;
          }
          if (await ctx.get("busy:" + name)) {
            counties[name] = cooldown ? "cooldown" : "running";
            continue;
          }
          if (!c.prepare && diskPaused) {
            counties[name] = "disk-pressure";
            continue;
          }
          // Ownership comes from the configuration alone (config `owner` must
          // be this node); there is no per-pass storage round trip.
          const pin =
            !c.prepare && cfg.updates
              ? await ctx.run("package", async () => {
                  try {
                    return (await resolvePackage(cfg.updates!, name)) ?? {};
                  } catch {
                    return false as const;
                  }
                })
              : {};
          counties[name] = pin
            ? cooldown
              ? "cooldown"
              : "assigned"
            : "package error";
          if (pin && c.prepare) {
            if (challenged) counties[name] = "challenge";
            else if (diskPaused) counties[name] = "disk-pressure";
            const now = await ctx.date.now();
            for (const stage of ["prepare", "transform", "publish"] as const) {
              if (
                (stage === "prepare" &&
                  (challenged || cooldown || diskPaused)) ||
                (stage === "transform" && !c.prepare.transform) ||
                (stage === "publish" && !c.publish?.enabled)
              )
                continue;
              const key = name + "-" + stage;
              if (
                ((await ctx.get<number>("busy:cli:" + key)) ?? 0) > now ||
                ((await ctx.get<number>("after:" + key)) ?? 0) > now
              )
                continue;
              ctx.set("busy:cli:" + key, now + 86400000);
              ctx.set("after:" + key, now + 60000);
              ctx
                .objectSendClient(mining, key)
                .advance({ c: { ...c, county: name }, stage });
            }
          } else if (pin) {
            ctx.set("busy:" + name, true);
            ctx
              .objectSendClient(county, name)
              .advance({ c: { ...c, ...pin, county: name }, cooldown });
          }
        }
        // Trailing cli-configurations auto-refresh & unattended legacy migration.
        // Placed after the existing loop and gated on a settled version pass so
        // passes started by the previous release replay identically and a rolled-
        // back release can never switch a county's config or adoption state.
        const lastFleet = await ctx.get<{
          version?: string;
          draining?: boolean;
        }>("status");
        const versionSettled =
          lastFleet?.version === runningVersion && !lastFleet.draining;
        if (versionSettled) {
          const REJECT_TTL_MS = 3_600_000;
          const MAX_DRAIN_FAILS = 3;
          const now = await ctx.date.now();
          const armedPauses = new Set<string>();
          const releasePause = async (entryName: string) => {
            ctx.clear("legacyPause:" + entryName);
            ctx.clear(`after:${entryName}-prepare`);
            ctx.clear(`after:${entryName}-publish`);
            ctx.clear("publishNudge:" + entryName);
            ctx.clear("migrDrainSent:" + entryName);
            ctx.clear("migrDrainFails:" + entryName);
            if ((await ctx.get("busy:" + entryName)) === "migrating")
              ctx.clear("busy:" + entryName);
          };

          if (cliConfigs && cliConfigAutoEnabled(cfg.cliConfigurations)) {
            // 1. Auto-pull cli-configurations updates for running dataGroups counties.
            for (const [name, c] of Object.entries(cfg.counties)) {
              if (
                !c.enabled ||
                !isSharedInputCounty(c) ||
                c.publish?.verificationId
              )
                continue;
              let fingerprint: string;
              try {
                fingerprint = planFingerprint(name, c);
              } catch {
                continue;
              }
              if (fingerprintVerificationSubset(fingerprint)) continue;
              const existing = await ctx.get<PinnedCountyPlan>("plan:" + name);
              const adopting = await ctx.get<PinnedCountyPlan>(
                "adopting:" + name,
              );
              if (adopting || existing?.fingerprint !== fingerprint) continue;
              const plan = existing.plan;
              const savedTree = await ctx.get<{
                configCommit: string;
                treeSha: string;
              }>("cliConfigTree:" + name);
              const rejected = await ctx.get<{
                treeSha: string;
                until: number;
              }>("cliConfigRejected:" + name);
              const activeRejectedTree =
                rejected && rejected.until > now ? rejected.treeSha : null;
              const refreshed = await ctx.run(
                "check-cli-config:" + name,
                async () => {
                  try {
                    const tree = await cliConfigs.countyTree(
                      plan.state,
                      plan.scriptCounty,
                    );
                    if (!tree) return null;
                    if (tree.headSha === plan.configCommit)
                      return { sameTree: tree.countyTreeSha };
                    const pinnedTreeSha =
                      savedTree?.configCommit === plan.configCommit
                        ? savedTree.treeSha
                        : await cliConfigs.countyTreeAtCommit(
                            plan.configCommit,
                            plan.state,
                            plan.scriptCounty,
                          );
                    if (!pinnedTreeSha) return null;
                    if (pinnedTreeSha === tree.countyTreeSha)
                      return { sameTree: tree.countyTreeSha };
                    if (activeRejectedTree === tree.countyTreeSha) return null;
                    let cli: Awaited<
                      ReturnType<typeof resolveSharedCli>
                    >["cli"];
                    let nextPlan: CountyPlan;
                    try {
                      ({ cli } = await resolveSharedCli());
                      nextPlan = await planCounty(
                        pinnedCli(cli, tree.headSha),
                        name,
                        c,
                      );
                    } catch (e) {
                      const msg = errText(e);
                      if (!isTransientPlanError(msg)) {
                        console.warn(
                          `Skipping incompatible cli-configurations update for ${name} (${tree.headSha.slice(0, 8)}):`,
                          msg,
                        );
                        return { rejectedTreeSha: tree.countyTreeSha };
                      }
                      console.warn(
                        `Deferring cli-configurations check for ${name}:`,
                        msg,
                      );
                      return null;
                    }
                    try {
                      await validatePlannedCounty(cfg, name, c, nextPlan);
                    } catch (e) {
                      console.warn(
                        `Skipping cli-configurations update for ${name} (${tree.headSha.slice(0, 8)}):`,
                        errText(e),
                      );
                      return { rejectedTreeSha: tree.countyTreeSha };
                    }
                    return { nextPlan, treeSha: tree.countyTreeSha };
                  } catch (e) {
                    console.warn(
                      `Deferring cli-configurations check for ${name}:`,
                      errText(e),
                    );
                    return null;
                  }
                },
              );
              if (!refreshed) continue;
              if ("sameTree" in refreshed) {
                if (
                  savedTree?.configCommit !== plan.configCommit ||
                  savedTree.treeSha !== refreshed.sameTree
                )
                  ctx.set("cliConfigTree:" + name, {
                    configCommit: plan.configCommit,
                    treeSha: refreshed.sameTree,
                  });
              } else if ("rejectedTreeSha" in refreshed) {
                ctx.set("cliConfigRejected:" + name, {
                  treeSha: refreshed.rejectedTreeSha,
                  until: now + REJECT_TTL_MS,
                });
              } else {
                ctx.set("adopting:" + name, {
                  plan: refreshed.nextPlan,
                  fingerprint,
                });
                ctx.set("cliConfigTree:" + name, {
                  configCommit: refreshed.nextPlan.configCommit,
                  treeSha: refreshed.treeSha,
                });
                ctx.clear("cliConfigRejected:" + name);
                await queueReconcile(ctx);
              }
            }

            // 2. Unattended migration of legacy counties to dataGroups.
            if (options?.migrateLegacySettings && options?.rawConfig) {
              const eligibleLegacy = groupEligibleLegacyCounties(cfg);
              for (const [fips, { canonical, entries }] of eligibleLegacy) {
                const digest = legacyEntriesDigest(entries);
                const rejected = await ctx.get<{
                  treeSha: string;
                  digest: string;
                  until: number;
                }>("legacyMigrRejected:" + fips);
                const cached = await ctx.get<{
                  treeSha: string;
                  digest: string;
                  candidate: LegacyMigrationCandidate;
                }>("legacyMigrCandidate:" + fips);

                const checked = await ctx.run(
                  "check-legacy-migration:" + fips,
                  async () => {
                    try {
                      const tree = await cliConfigs.countyTree(
                        canonical.state,
                        canonical.scriptCounty,
                      );
                      if (!tree) return null;
                      if (
                        cached?.treeSha === tree.countyTreeSha &&
                        cached.digest === digest
                      )
                        return { reused: true as const };
                      if (
                        rejected &&
                        rejected.until > now &&
                        rejected.treeSha === tree.countyTreeSha &&
                        rejected.digest === digest
                      )
                        return null;
                      const { cli } = await resolveSharedCli();
                      const res = await buildLegacyMigrationCandidate({
                        cfg,
                        rawConfig: options.rawConfig!(),
                        canonical,
                        entries,
                        headSha: tree.headSha,
                        countyTreeSha: tree.countyTreeSha,
                        cli,
                      });
                      if (res.kind === "transient") return null;
                      if (res.kind === "incompatible")
                        return { reject: tree.countyTreeSha };
                      return { candidate: res.candidate };
                    } catch (e) {
                      console.warn(
                        `Deferring legacy migration check for ${fips}:`,
                        errText(e),
                      );
                      return null;
                    }
                  },
                );
                if (!checked) continue;
                if ("reject" in checked) {
                  ctx.set("legacyMigrRejected:" + fips, {
                    treeSha: checked.reject,
                    digest,
                    until: now + REJECT_TTL_MS,
                  });
                  ctx.clear("legacyMigrCandidate:" + fips);
                  continue;
                }
                const candidate =
                  "reused" in checked ? cached!.candidate : checked.candidate;
                if (!("reused" in checked))
                  ctx.set("legacyMigrCandidate:" + fips, {
                    treeSha: candidate.countyTreeSha,
                    digest,
                    candidate,
                  });
                const entryNames = candidate.entries.map((e) => e.name);

                // Phase 1a: For legacy archive/mortgage entries, wait for
                // DocumentLedger queues, HarvestCounty gaps, and active recent
                // windows to settle. Not adding to `armedPauses` ensures any
                // previously armed pause is released by the sweep below so
                // HarvestCounty can resume and drain them.
                let archiveSettling = false;
                const snapshots: Record<string, LegacySourceSnapshot> = {};
                for (const entry of candidate.entries) {
                  if (entry.config.prepare) continue;
                  const harvestProgress = await ctx
                    .objectClient(county, entry.name)
                    .status();
                  const gaps = await ctx
                    .objectClient(county, entry.name)
                    .gaps();
                  const ledgerCounts = await ctx
                    .objectClient(ledger, entry.name)
                    .status();
                  const pendingRows = ledgerCounts
                    ? ledgerCounts.recent +
                      ledgerCounts.history +
                      ledgerCounts.recovery +
                      ledgerCounts.delayed +
                      ledgerCounts.review
                    : 0;
                  if (
                    pendingRows > 0 ||
                    gaps.length > 0 ||
                    harvestProgress?.recent
                  ) {
                    archiveSettling = true;
                    break;
                  }
                  const harvestCursor = entry.config.backfill
                    ? await ctx
                        .objectClient(county, entry.name)
                        .cursor(entry.config.backfill.pass)
                    : null;
                  snapshots[entry.name] = { harvestProgress, harvestCursor };
                }
                if (archiveSettling) continue;

                // Wait for any already-running legacy worker to finish while
                // holding the pause on new legacy fetches/nudges.
                const armPause = async () => {
                  for (const entry of candidate.entries) {
                    armedPauses.add(entry.name);
                    counties[entry.name] = "migrating";
                    ctx.set("legacyPause:" + entry.name, true);
                    if (entry.config.prepare) {
                      ctx.set(`after:${entry.name}-prepare`, now + 86400000);
                      ctx.set(`after:${entry.name}-publish`, now + 86400000);
                    } else {
                      if ((await ctx.get("busy:" + entry.name)) !== true)
                        ctx.set("busy:" + entry.name, "migrating");
                      ctx.set("publishNudge:" + entry.name, now + 86400000);
                    }
                  }
                };
                await armPause();

                let legacyBusy = false;
                for (const entry of candidate.entries) {
                  if (entry.config.prepare) {
                    for (const stage of ["prepare", "transform", "publish"]) {
                      const key = `busy:cli:${entry.name}-${stage}`;
                      const until = await ctx.get<number>(key);
                      if (until && until > now) legacyBusy = true;
                      else if (until) ctx.clear(key);
                    }
                  } else {
                    if ((await ctx.get("busy:" + entry.name)) === true)
                      legacyBusy = true;
                    const pubBusy = await ctx.get<number>(
                      "publishing:" + entry.name,
                    );
                    if (pubBusy && now - pubBusy < 86400000) legacyBusy = true;
                  }
                }
                if (legacyBusy) continue;

                // Phase 1b: Drain untransformed raw downloads. The main loop
                // already dispatches MiningWorker/*-transform respecting `after:`
                // backoff; for archive/mortgage we dispatch MortgagePublisher.
                let drainingRaw = false;
                let blockedRaw = false;
                let deferredRaw = false;
                for (const entry of candidate.entries) {
                  if (entry.config.prepare) {
                    const pending = await ctx.run(
                      "legacy-pending-prepare:" + entry.name,
                      async () => {
                        try {
                          return await pendingPrepareTransforms(root, entry);
                        } catch (e) {
                          console.warn(
                            `Deferring pending-prepare check for ${entry.name}:`,
                            errText(e),
                          );
                          return -1;
                        }
                      },
                    );
                    if (pending < 0) {
                      deferredRaw = true;
                      break;
                    }
                    if (pending > 0) {
                      if (!entry.config.prepare.transform) {
                        blockedRaw = true;
                        break;
                      }
                      drainingRaw = true;
                    }
                  } else {
                    const docState = await ctx.run(
                      "legacy-pending-mortgage:" + entry.name,
                      async () => {
                        try {
                          return await pendingMortgageDocs(
                            root,
                            archive,
                            entry,
                          );
                        } catch (e) {
                          console.warn(
                            `Deferring pending-mortgage check for ${entry.name}:`,
                            errText(e),
                          );
                          return "deferred" as const;
                        }
                      },
                    );
                    if (docState === "deferred") {
                      deferredRaw = true;
                      break;
                    }
                    if (docState === "blocked") {
                      blockedRaw = true;
                      break;
                    }
                    if (docState === "needs-build") {
                      const pubStatus = await ctx
                        .objectClient(publisher, entry.name)
                        .status();
                      const lastAttempt =
                        "lastAttempt" in pubStatus
                          ? (pubStatus.lastAttempt ?? 0)
                          : 0;
                      const sentAt = await ctx.get<number>(
                        "migrDrainSent:" + entry.name,
                      );
                      if (
                        pubStatus.stage === "transform" ||
                        pubStatus.stage === "assemble"
                      ) {
                        drainingRaw = true;
                      } else if (
                        sentAt &&
                        now - sentAt < 86400000 &&
                        lastAttempt < sentAt
                      ) {
                        drainingRaw = true;
                      } else if (
                        sentAt &&
                        lastAttempt >= sentAt &&
                        pubStatus.stage === "blocked"
                      ) {
                        blockedRaw = true;
                        break;
                      } else if (
                        sentAt &&
                        lastAttempt >= sentAt &&
                        pubStatus.stage === "failed"
                      ) {
                        ctx.clear("migrDrainSent:" + entry.name);
                        const fails =
                          ((await ctx.get<number>(
                            "migrDrainFails:" + entry.name,
                          )) ?? 0) + 1;
                        ctx.set("migrDrainFails:" + entry.name, fails);
                        if (fails >= MAX_DRAIN_FAILS) {
                          blockedRaw = true;
                          break;
                        }
                        deferredRaw = true;
                        break;
                      } else {
                        ctx.set("migrDrainSent:" + entry.name, now);
                        ctx
                          .objectSendClient(publisher, entry.name)
                          .run({ dryRun: true });
                        drainingRaw = true;
                      }
                    }
                  }
                }
                if (blockedRaw) {
                  for (const name of entryNames) armedPauses.delete(name);
                  ctx.set("legacyMigrRejected:" + fips, {
                    treeSha: candidate.countyTreeSha,
                    digest,
                    until: now + REJECT_TTL_MS,
                  });
                  ctx.clear("legacyMigrCandidate:" + fips);
                  continue;
                }
                if (drainingRaw || deferredRaw) continue;

                // Phase 2: Snapshot prepare cursors, seed county DB, write
                // adoption hints, and atomically update settings.
                for (const entry of candidate.entries) {
                  if (!entry.config.prepare) continue;
                  const prepareStatus =
                    (await ctx
                      .objectClient(mining, entry.name + "-prepare")
                      .status()) ?? undefined;
                  snapshots[entry.name] = { prepareStatus };
                }

                const plannedByCounty: Record<string, string[]> = {};
                for (const [otherName, otherCfg] of Object.entries(
                  cfg.counties,
                )) {
                  if (!otherCfg.enabled || !isSharedInputCounty(otherCfg))
                    continue;
                  const p = await ctx.get<PinnedCountyPlan>(
                    "plan:" + otherName,
                  );
                  if (p)
                    plannedByCounty[otherName] = Object.keys(p.plan.sources);
                }
                plannedByCounty[candidate.targetName] = Object.keys(
                  candidate.plan.sources,
                );

                const committed = await ctx.run(
                  "commit-legacy-migration:" + fips,
                  async () => {
                    try {
                      await commitLegacyDbMigration({
                        root,
                        candidate,
                        snapshots,
                        now,
                      });
                      const assigned = await archive.get(
                        ownerKey(candidate.targetName),
                      );
                      if (!assigned)
                        await archive.put(
                          ownerKey(candidate.targetName),
                          ownerMarker(candidate.checkedCounty),
                        );
                      else if (
                        !assigned.equals(ownerMarker(candidate.checkedCounty))
                      )
                        throw Error(
                          "Owner marker mismatch for " + candidate.targetName,
                        );
                      await options.migrateLegacySettings!({
                        remove: entryNames,
                        targetName: candidate.targetName,
                        county: candidate.rawCounty,
                        planned: plannedByCounty,
                      });
                      return { ok: true as const };
                    } catch (e) {
                      const msg = errText(e);
                      const transient =
                        msg.includes("Release pending") ||
                        msg.includes("Settings are not committed yet");
                      console.warn(
                        `Legacy migration ${transient ? "deferred" : "rejected"} for ${fips}:`,
                        msg,
                      );
                      return { ok: false as const, transient };
                    }
                  },
                );
                if (!committed.ok) {
                  if (!committed.transient) {
                    for (const name of entryNames) armedPauses.delete(name);
                    ctx.set("legacyMigrRejected:" + fips, {
                      treeSha: candidate.countyTreeSha,
                      digest,
                      until: now + REJECT_TTL_MS,
                    });
                    ctx.clear("legacyMigrCandidate:" + fips);
                  }
                  continue;
                }

                const fp = planFingerprint(
                  candidate.targetName,
                  candidate.checkedCounty,
                );
                ctx.set("plan:" + candidate.targetName, {
                  plan: candidate.plan,
                  fingerprint: fp,
                });
                ctx.set("cliConfigTree:" + candidate.targetName, {
                  configCommit: candidate.plan.configCommit,
                  treeSha: candidate.countyTreeSha,
                });
                ctx.clear("legacyMigrRejected:" + fips);
                ctx.clear("legacyMigrCandidate:" + fips);
                for (const oldName of entryNames) {
                  armedPauses.delete(oldName);
                  await releasePause(oldName);
                  for (const stage of ["prepare", "transform", "publish"])
                    ctx.clear(`busy:cli:${oldName}-${stage}`);
                  ctx.clear(`after:${oldName}-transform`);
                  ctx.clear("publishing:" + oldName);
                }
                await queueReconcile(ctx);
              }
            }
          }

          // Sweep any legacyPause:* not actively armed on this pass (e.g.
          // unsettled archive queue, rejected/failed migration, removed entry,
          // shrunk subset, or cliConfigurations flipped to false).
          let releasedAny = false;
          for (const key of await ctx.stateKeys()) {
            if (!key.startsWith("legacyPause:")) continue;
            const pausedName = key.slice("legacyPause:".length);
            if (armedPauses.has(pausedName)) continue;
            await releasePause(pausedName);
            releasedAny = true;
          }
          if (releasedAny) await queueReconcile(ctx);
        }

        const settings: Record<string, string> = {};
        for (const [name, c] of Object.entries(cfg.counties))
          if (c.enabled) settings[name] = settingsOf({ ...c, county: name });
        ctx.set("status", {
          checkedAt: await ctx.date.now(),
          counties,
          settings,
          version: runningVersion,
        });
        await keepQueued(ctx);
        return null;
      },
      // Runs every minute. A crash can lose the call that starts a feeder, and
      // records waiting for a retry have nobody else to start it.
      feed: r.handlers.object.shared(async (ctx: r.ObjectSharedContext) => {
        if ((await ctx.get<FleetStatus>("status"))?.draining) return;
        const cfg = await ctx.run("read-config", load);
        const now = await ctx.date.now();
        for (const [county, c] of Object.entries(cfg.counties)) {
          if (!c.enabled || !isSharedInputCounty(c)) continue;
          const pinned = await ctx.get<PinnedCountyPlan>("plan:" + county);
          if (!pinned) continue;
          const { plan, fingerprint } = pinned;
          const hasWork = await ctx.run("find-records:" + county, async () => {
            try {
              return (
                planFingerprint(county, c) === fingerprint &&
                countyMigrated(root, plan.fips) &&
                nextRecords(databases.get(plan.fips), plan, now, 1).length > 0
              );
            } catch (e) {
              console.error(county, "find-records", errText(e));
              return false;
            }
          });
          if (hasWork)
            ctx
              .objectSendClient(feeder, plan.fips)
              .run({ c: { ...c, county }, plan });
        }
      }),
      status: r.handlers.object.shared(async (ctx: r.ObjectSharedContext) =>
        ctx.get("status"),
      ),
    },
  });
  return {
    definitions: [
      fleet,
      county,
      discovery,
      worker,
      ledger,
      nodeUpdater,
      pacer,
      providerPacer,
      publisher,
      mining,
      sources,
      fetchRecord(fetchDeps),
      inputArchive,
      datasetTracker,
      assembler,
      transforms,
      redo,
      feeder,
      recordRuns,
      inputCleanup,
      publicationHandoff,
      sharedPub,
      migration.definition,
      gc.collector,
      gc.sweep,
    ],
    fleet,
    countyDbs: databases,
    close: async () => {
      await migration.close();
      await Promise.all(runners.map((runner) => runner.close()));
      databases.close();
    },
  };
}
