import { rejected } from "./platform.ts";
import * as r from "@restatedev/restate-sdk";
import { createArchive, type Row } from "./archive.ts";
import { createRunner } from "./runner.ts";
import type { Config, County } from "./config.ts";
import { ledger, type Lane, type Outcome } from "./ledger.ts";
import { day, schedule, type Window } from "./schedule.ts";
import { cachedSlice, discover, type Slice } from "./discovery.ts";
import { requestGate, sitePacer } from "./pacer.ts";
import { nodeUpdater, resolvePackage, runningVersion } from "./updates.ts";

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
export function services(
  initial: Config,
  ingress: string,
  load: () => Promise<Config>,
) {
  const archive = createArchive(initial.storage);
  const runner = createRunner();
  const pacer = sitePacer(load);
  const ownerKey = (name: string) => "progress/owners/" + name + ".json";
  const owner = (c: Config["counties"][string]) =>
    Buffer.from(JSON.stringify({ nodeId: c.owner, generation: c.generation }));
  async function verify(c: County) {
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
      !(await archive.get(ownerKey(c.county)))?.equals(owner(c))
    )
      throw Error("Assignment changed");
  }
  const gate = (c: County) => requestGate(ingress, c, () => verify(c));
  const worker = r.service({
    name: "DocumentWorker",
    options: { ingressPrivate: true },
    handlers: {
      fetch: async (ctx: r.Context, { c, row }: { c: County; row: Row }) =>
        ctx.run("download", async (): Promise<Outcome> => {
          const access = gate(c);
          try {
            if (await archive.has(row)) return "skipped";
            const t = Date.now();
            const doc = await runner.fetch(c, row, access);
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
            return "stored";
          } catch {
            return access.blocked ? "blocked" : "transient";
          }
        }),
    },
  });
  const discovery = discover(archive, runner, gate, verify);
  const county = r.object({
    name: "HarvestCounty",
    handlers: {
      status: r.handlers.object.shared(async (ctx: r.ObjectSharedContext) =>
        ctx.get<Progress>("progress"),
      ),
      gaps: r.handlers.object.shared(
        async (ctx: r.ObjectSharedContext) =>
          (await ctx.get<Gap[]>("gaps")) ?? [],
      ),
      advance: r.handlers.object.exclusive(
        { ingressPrivate: true },
        async (ctx: r.ObjectContext, c: County): Promise<void> => {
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
              // Drain consecutive archive hits without waiting for the next poll.
              // Bound the journal and leave at most one portal fetch per turn.
              for (let i = 0; i < 32; i++) {
                const item = await queue.next(lane);
                if (!item) return i > 0;
                year = item.row.recordDate.slice(0, 4);
                const result = await ctx
                  .serviceClient(worker)
                  .fetch({ c, row: item.row });
                await queue.finish({ lane, result, retryMs: c.retryMs });
                if (result === "blocked")
                  progress.blockedUntil = (await ctx.date.now()) + c.retryMs;
                if (result === "skipped") continue;
                if (result === "stored") progress.lastCommit = now;
                break;
              }
              return true;
            }
            async function search(lane: Lane, slice: Slice, attempt = 0) {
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
            ctx.objectSendClient(fleet, initial.nodeId).done(ctx.key);
          }
        },
      ),
    },
  });
  const fleet = r.object({
    name: "HarvestFleet",
    handlers: {
      done: r.handlers.object.exclusive(
        { ingressPrivate: true },
        async (ctx: r.ObjectContext, name: string): Promise<void> => {
          ctx.clear("busy:" + name);
        },
      ),
      reconcile: async (ctx: r.ObjectContext): Promise<string | null> => {
        const cfg = await ctx.run("read-config", async () =>
          load().catch(() => null),
        );
        if (!cfg) {
          ctx.set("status", { error: "Invalid configuration" });
          return null;
        }
        if (
          ctx.key !== initial.nodeId ||
          cfg.nodeId !== initial.nodeId ||
          JSON.stringify(initial.storage) !== JSON.stringify(cfg.storage)
        )
          throw new r.TerminalError(
            "Restart needed for storage or identity change",
          );
        const counties: Record<string, string> = {};
        if (
          cfg.platform &&
          cfg.platform.directory === process.env.MINING_RELEASES &&
          process.send
        ) {
          ctx.objectSendClient(nodeUpdater, cfg.nodeId).platform(cfg.platform);
          const stage = await ctx
            .objectClient(nodeUpdater, cfg.nodeId)
            .platformStatus();
          if (stage?.version && stage.version !== runningVersion) {
            const version = stage.version;
            const allowed = await ctx.run(
              "check-rejected",
              async () => (await rejected(cfg.platform!.directory)) !== version,
            );
            if (allowed) {
              const busy = (await ctx.stateKeys()).some((key) =>
                key.startsWith("busy:"),
              );
              ctx.set("status", {
                draining: true,
                version,
                checkedAt: await ctx.date.now(),
              });
              return busy ? null : version;
            }
          }
        }
        if (cfg.updates)
          ctx.objectSendClient(nodeUpdater, cfg.nodeId).reconcile(cfg.updates);
        for (const [name, c] of Object.entries(cfg.counties)) {
          if (!c.enabled) {
            counties[name] = "disabled";
            continue;
          }
          const site = await ctx.objectClient(pacer, c.site).status();
          if (
            site?.challengedAt !== undefined &&
            site.challengedAt >= c.pacing.clearChallenge
          ) {
            counties[name] = "challenge";
            continue;
          }
          if (site && site.next - (await ctx.date.now()) > 15000) {
            counties[name] = "cooldown";
            continue;
          }
          if (await ctx.get("busy:" + name)) {
            counties[name] = "running";
            continue;
          }
          const pin = await ctx.run("assignment", async () => {
            try {
              const assigned = await archive.get(ownerKey(name));
              if (!assigned) await archive.put(ownerKey(name), owner(c));
              else if (!assigned.equals(owner(c))) return null;
              return cfg.updates
                ? ((await resolvePackage(cfg.updates, name)) ?? {})
                : {};
            } catch {
              return false as const;
            }
          });
          counties[name] = pin
            ? "assigned"
            : pin === null
              ? "owner mismatch"
              : "assignment or package error";
          if (pin) {
            ctx.set("busy:" + name, true);
            ctx
              .objectSendClient(county, name)
              .advance({ ...c, ...pin, county: name });
          }
        }
        ctx.set("status", {
          checkedAt: await ctx.date.now(),
          counties,
          version: runningVersion,
        });
        return null;
      },
      status: r.handlers.object.shared(async (ctx: r.ObjectSharedContext) =>
        ctx.get("status"),
      ),
    },
  });
  return {
    definitions: [fleet, county, discovery, worker, ledger, nodeUpdater, pacer],
    close: runner.close,
  };
}
