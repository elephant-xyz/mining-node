import type { County } from "./config.ts";
export type SiteState = State;
type State = {
  leases: Record<string, number>;
  groups?: Record<string, string>;
  next: number;
  challengedAt?: number;
  day: number;
  count: number;
  // The learned spacing between request starts, seeded from minGapMs.
  gap?: number;
};
// Each success shortens the gap a little; a push-back doubles it, counting
// from at least this much so that a site without spacing slows down too.
const pushBack = 250;
const ceiling = 60000;
function adapt(gap: number, status: number) {
  if ([403, 429, 503].includes(status))
    return Math.min(ceiling, Math.max(pushBack, gap) * 2);
  if (status < 200 || status >= 400) return gap;
  // Rounding down keeps small gaps shrinking all the way to 0.
  return Math.floor(gap * 0.98);
}
export function permit(
  s: State | undefined,
  p: County["pacing"],
  now: number,
  id: string,
  leaseMs = 300000,
): {
  state: State;
  id?: string;
  wait?: number;
  blocked?: boolean;
  gap?: number;
} {
  const day = Math.floor(now / 86400000);
  const state = s ?? { leases: {}, next: 0, day, count: 0 };
  if (state.challengedAt !== undefined) {
    if (p.clearChallenge <= state.challengedAt) return { state, blocked: true };
    delete state.challengedAt;
  }
  if (state.day !== day) {
    state.day = day;
    state.count = 0;
  }
  for (const [key, expires] of Object.entries(state.leases))
    if (expires <= now) {
      delete state.leases[key];
      delete state.groups?.[key];
    }
  if (state.next > now) return { state, wait: state.next - now };
  const cap = p.dailyCap ?? Infinity;
  if (state.count >= cap) return { state, wait: (day + 1) * 86400000 - now };
  const leases = Object.values(state.leases);
  if (leases.length >= p.concurrency)
    // A slot is normally freed long before its lease expires, so ask again soon.
    // ponytail: after a crash this waits out the leftover leases, holding up the
    // other sites of a provider group; wait outside the queue if that matters.
    return { state, wait: Math.min(100, Math.min(...leases) - now) };
  state.count++;
  state.gap ??= p.minGapMs;
  if (p.fixedGap) state.gap = Math.max(state.gap, p.minGapMs);
  const gap = state.gap;
  state.next = Math.max(
    now + gap,
    state.count >= cap ? (day + 1) * 86400000 : 0,
  );
  state.leases[id] = now + leaseMs;
  return { state, id, gap };
}
function cooldown(status: number, now: number, retryAfter?: string) {
  if (![403, 429, 503].includes(status)) return 0;
  const raw = retryAfter?.trim() ?? "";
  const until = /^\d+$/.test(raw) ? now + Number(raw) * 1000 : Date.parse(raw);
  return Math.max(
    now + (status === 503 ? pushBack : 900000),
    Number.isSafeInteger(until) ? until : 0,
  );
}
export function report(
  s: State,
  id: string,
  status: number,
  now: number,
  retryAfter?: string,
) {
  if (s.leases[id]) {
    s.next = Math.max(s.next, cooldown(status, now, retryAfter));
    if (s.gap !== undefined) s.gap = adapt(s.gap, status);
  }
  delete s.leases[id];
  delete s.groups?.[id];
  return s;
}

import { randomUUID } from "node:crypto";
import * as r from "@restatedev/restate-sdk";
import { setTimeout as wait } from "node:timers/promises";
import {
  isSharedInputCounty,
  resolveSourceConfig,
  type Config,
  type PacingPolicy,
} from "./config.ts";
import type { Gate } from "./runner.ts";

// Restate needs its own combinator for durable calls; test fakes return
// plain promises.
export function all<T>(calls: Promise<T>[]): Promise<T[]> {
  return calls.every(r.isRestatePromise)
    ? r.RestatePromise.all(calls as r.RestatePromise<T>[])
    : Promise.all(calls);
}

export type PacingTarget = {
  county: string;
  sourceId?: string;
  site: string;
  pacing: PacingPolicy;
  leaseMs?: number;
};

export type PacerSync = {
  next?: number;
  gap?: number;
  day?: number;
  count?: number;
  clear?: number;
  group?: string;
  groupUntil?: number;
  challengedAt?: number;
};

/** A permit outlives the longest request it can cover. */
export const permitMs = (timeoutMs = 0) => Math.max(300000, timeoutMs + 120000);

function resolvePacingTarget(cfg: Config, county: string, sourceId?: string) {
  const c = cfg.counties[county];
  if (!c) return null;
  if (sourceId !== undefined) {
    if (!isSharedInputCounty(c)) return null;
    try {
      const source = resolveSourceConfig(c, sourceId);
      return {
        enabled: c.enabled,
        site: source.site,
        pacing: source.pacing,
        leaseMs: permitMs(source.timeoutMs),
      };
    } catch {
      return null;
    }
  }
  if (isSharedInputCounty(c)) return null;
  return {
    enabled: c.enabled,
    site: c.site,
    pacing: c.pacing,
    leaseMs: permitMs(c.prepare?.timeoutMs),
  };
}
// A provider can throttle several independent clerk sites together.
// Never share their challenge clearances, ownership, or daily accounting.
export const providerPacer = r.object({
  name: "ProviderPacer",
  handlers: {
    reserve: r.handlers.object.exclusive(
      { ingressPrivate: true },
      async (ctx: r.ObjectContext, gap: number) => {
        const now = await ctx.date.now();
        const next = (await ctx.get<number>("next")) ?? 0;
        if (next > now) return next - now;
        ctx.set("next", now + gap);
        return 0;
      },
    ),
    extend: r.handlers.object.exclusive(
      { ingressPrivate: true },
      async (ctx: r.ObjectContext, until: number) => {
        ctx.set("next", Math.max(until, (await ctx.get<number>("next")) ?? 0));
      },
    ),
    status: r.handlers.object.shared(async (ctx: r.ObjectSharedContext) =>
      ctx.get<number>("next"),
    ),
  },
});
export function sitePacer(load: () => Promise<Config>) {
  return r.object({
    name: "SitePacer",
    handlers: {
      acquire: async (
        ctx: r.ObjectContext,
        { county, sourceId }: { county: string; sourceId?: string },
      ) => {
        const policy = ctx.run("policy", async () =>
          resolvePacingTarget(await load(), county, sourceId),
        );
        const saved = ctx.get<State>("site");
        const now = ctx.date.now();
        // Waiting for both durable steps at once saves a round trip.
        await all<unknown>([policy, now]);
        const target = await policy;
        if (!target?.enabled || target.site !== ctx.key)
          return { blocked: true };
        const { state, ...decision } = permit(
          (await saved) ?? undefined,
          target.pacing,
          await now,
          ctx.rand.uuidv4(),
          target.leaseMs,
        );
        const group = target.pacing.group;
        if (decision.id && group) {
          const delay = await ctx
            .objectClient(providerPacer, group.name)
            .reserve(decision.gap ?? target.pacing.minGapMs);
          if (delay) return { wait: delay };
          (state.groups ??= {})[decision.id] = group.name;
        }
        ctx.set("site", state);
        ctx.set("clear", target.pacing.clearChallenge);
        return decision;
      },
      release: async (
        ctx: r.ObjectContext,
        {
          id,
          status,
          retryAfter,
        }: { id: string; status: number; retryAfter?: string },
      ) => {
        const state = await ctx.get<State>("site");
        const group = state?.groups?.[id];
        if (state?.leases[id]) {
          const now = await ctx.date.now();
          const until = cooldown(status, now, retryAfter);
          if (group && until > now)
            await ctx.objectClient(providerPacer, group).extend(until);
          ctx.set("site", report(state, id, status, now, retryAfter));
        }
        return true;
      },
      challenge: async (
        ctx: r.ObjectContext,
        request:
          | { id: string }
          | { county: string; sourceId?: string; clear: number },
      ) => {
        let state = await ctx.get<State>("site");
        // A late challenge must never lower a newer hold.
        const clear = Math.max(
          (await ctx.get<number>("clear")) ?? 0,
          state?.challengedAt ?? 0,
        );
        if ("id" in request) {
          if (!state?.leases[request.id]) return false;
          state.challengedAt = clear;
        } else {
          const target = await ctx.run("policy", async () =>
            resolvePacingTarget(await load(), request.county, request.sourceId),
          );
          if (
            target?.site !== ctx.key ||
            request.clear !== target.pacing.clearChallenge ||
            request.clear < clear
          )
            return false;
          state ??= { leases: {}, next: 0, day: 0, count: 0 };
          state.challengedAt = request.clear;
        }
        ctx.set("site", state);
        ctx.console.warn("Human review required for site", ctx.key);
        return true;
      },
      sync: async (ctx: r.ObjectContext, req: PacerSync) => {
        const now = await ctx.date.now();
        const state = (await ctx.get<State>("site")) ?? {
          leases: {},
          next: 0,
          day: req.day ?? Math.floor(now / 86400000),
          count: 0,
        };
        if (req.next !== undefined) state.next = Math.max(state.next, req.next);
        if (req.gap !== undefined) state.gap = req.gap;
        if (req.day !== undefined && req.count !== undefined) {
          if (req.day > state.day) {
            state.day = req.day;
            state.count = req.count;
          } else if (req.day === state.day) {
            state.count = Math.max(state.count, req.count);
          }
        }
        if (req.challengedAt !== undefined) {
          state.challengedAt = Math.max(
            state.challengedAt ?? 0,
            req.challengedAt,
          );
          ctx.console.warn("Human review required for site", ctx.key);
        }
        if (req.group && req.groupUntil && req.groupUntil > now)
          await ctx
            .objectClient(providerPacer, req.group)
            .extend(req.groupUntil);
        ctx.set("site", state);
        if (req.clear !== undefined)
          ctx.set(
            "clear",
            Math.max((await ctx.get<number>("clear")) ?? 0, req.clear),
          );
        return true;
      },
      status: r.handlers.object.shared(async (ctx: r.ObjectSharedContext) =>
        ctx.get<State>("site"),
      ),
    },
  });
}

async function pacerCall<T>(
  ingress: string,
  path: string,
  body?: object,
  timeoutMs = 10_000,
): Promise<T> {
  const res = await fetch(`${ingress}/${path}`, {
    ...(body
      ? {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify(body),
        }
      : {}),
    signal: AbortSignal.timeout(timeoutMs),
  });
  if (!res.ok) throw Error("Pacer unavailable");
  return res.json();
}

type PendingPostChallenge = {
  county: string;
  sourceId?: string;
  clear: number;
};

type LocalSiteEntry = {
  state?: State;
  hydratedAt: number;
  clear: number;
  pendingChallenge?: number;
  pendingGroups?: Map<string, number>;
  pendingPostChallenges?: Set<PendingPostChallenge>;
  /** Refusals since the last success, without answers to `outdated`. */
  refusals?: number;
  /** Requests that were under way when the last hold began. */
  outdated?: Set<string>;
};

// One record can be off limits. This many refusals in a row, for any records,
// mean that the site refuses this node.
const REFUSALS = 5;

/**
 * In-process site pacer that runs the same pure `permit()` / `report()` state
 * machine in memory on the happy path and writes through to Restate `SitePacer`
 * only for durable transitions (challenges, 403/429/503 cooldowns, and each
 * request counted against a `dailyCap` that can be reached). Every request of
 * the node goes through one instance: the `SitePacer/acquire` handler cannot see
 * the slots taken here, and stays only because handlers are never removed.
 */
export function createLocalPacer(ingress: string, refreshMs = 2_000) {
  const starts = new Map<string, Promise<number>>();
  const ownPrefix = `lp-${randomUUID().slice(0, 8)}-`;
  const sites = new Map<string, LocalSiteEntry>();
  const providers = new Map<string, { next: number; hydratedAt: number }>();

  function mergeSite(entry: LocalSiteEntry, remote: State | null, now: number) {
    if (!remote) return;
    if (!entry.state) {
      entry.state = remote;
      return;
    }
    const local = entry.state;
    local.next = Math.max(local.next, remote.next);
    // A challenge can create the local state before the site was ever read.
    local.gap ??= remote.gap;
    if (remote.challengedAt !== undefined)
      local.challengedAt = Math.max(
        local.challengedAt ?? -Infinity,
        remote.challengedAt,
      );
    if (remote.day > local.day) {
      local.day = remote.day;
      local.count = remote.count;
    } else if (remote.day === local.day) {
      local.count = Math.max(local.count, remote.count);
    }
    for (const leaseId of Object.keys(local.leases))
      if (!leaseId.startsWith(ownPrefix)) delete local.leases[leaseId];
    for (const [leaseId, exp] of Object.entries(remote.leases))
      if (exp > now && !leaseId.startsWith(ownPrefix))
        local.leases[leaseId] = exp;
  }

  async function refresh<T extends { hydratedAt: number }>(
    entry: T,
    load: () => Promise<void>,
  ): Promise<T> {
    if (!entry.hydratedAt || Date.now() - entry.hydratedAt >= refreshMs) {
      await load();
      entry.hydratedAt = Date.now();
    }
    return entry;
  }

  function ensureSite(site: string): Promise<LocalSiteEntry> {
    let entry = sites.get(site);
    if (!entry) {
      entry = { hydratedAt: 0, clear: 0 };
      sites.set(site, entry);
    }
    return refresh(entry, async () => {
      const remote = await pacerCall<State | null>(
        ingress,
        `SitePacer/${site}/status`,
      );
      mergeSite(entry, remote, Date.now());
    });
  }

  function ensureProvider(
    group: string,
  ): Promise<{ next: number; hydratedAt: number }> {
    let entry = providers.get(group);
    if (!entry) {
      entry = { next: 0, hydratedAt: 0 };
      providers.set(group, entry);
    }
    return refresh(entry, async () => {
      const remote = await pacerCall<number | null>(
        ingress,
        `ProviderPacer/${group}/status`,
      );
      if (typeof remote === "number") entry.next = Math.max(entry.next, remote);
    });
  }

  async function syncState(
    site: string,
    state: State,
    clear: number,
    extra?: Partial<PacerSync>,
    timeoutMs = 10_000,
  ) {
    await pacerCall(
      ingress,
      `SitePacer/${site}/sync`,
      {
        next: state.next,
        gap: state.gap,
        day: state.day,
        count: state.count,
        clear,
        ...extra,
      },
      timeoutMs,
    );
  }

  async function flushSite(
    site: string,
    entry: LocalSiteEntry,
    timeoutMs = 10_000,
  ) {
    if (entry.state) {
      const now = Date.now();
      const groups: Array<[string, number]> = [];
      if (entry.pendingGroups) {
        for (const [group, until] of entry.pendingGroups) {
          if (until <= now) entry.pendingGroups.delete(group);
          else groups.push([group, until]);
        }
      }
      const challengedAt = entry.pendingChallenge;
      const first = groups[0];
      await syncState(
        site,
        entry.state,
        entry.clear,
        {
          ...(challengedAt !== undefined ? { challengedAt } : {}),
          ...(first ? { group: first[0], groupUntil: first[1] } : {}),
        },
        timeoutMs,
      );
      if (challengedAt !== undefined && entry.pendingChallenge === challengedAt)
        delete entry.pendingChallenge;
      if (first && entry.pendingGroups?.get(first[0]) === first[1])
        entry.pendingGroups.delete(first[0]);
      for (const [group, groupUntil] of groups.slice(1)) {
        await syncState(
          site,
          entry.state,
          entry.clear,
          { group, groupUntil },
          timeoutMs,
        );
        if (entry.pendingGroups?.get(group) === groupUntil)
          entry.pendingGroups.delete(group);
      }
    }
    if (entry.pendingPostChallenges?.size) {
      for (const pending of entry.pendingPostChallenges) {
        const accepted = await pacerCall<boolean>(
          ingress,
          `SitePacer/${site}/challenge`,
          pending,
          timeoutMs,
        );
        entry.pendingPostChallenges.delete(pending);
        if (accepted) {
          entry.state ??= { leases: {}, next: 0, day: 0, count: 0 };
          entry.state.challengedAt = Math.max(
            entry.state.challengedAt ?? -Infinity,
            pending.clear,
          );
        }
      }
    }
  }

  return {
    gate(
      c: PacingTarget,
      verify: () => Promise<void>,
    ): Gate & { blocked: boolean } {
      const held = new Set<string>();
      return {
        blocked: false,
        async acquire() {
          this.blocked = true;
          // A late answer from Restate can compress the gap between actual starts.
          // Queue only admission for this site. Downloads still run in parallel.
          // Queue by site as well as by group: a site can join or leave a group.
          const group = c.pacing.group;
          const keys = [c.site, ...(group ? ["group:" + group.name] : [])];
          const previous = keys.map((key) => starts.get(key) ?? 0);
          const turn = Promise.withResolvers<number>();
          for (const key of keys) starts.set(key, turn.promise);
          let next = Math.max(...(await Promise.all(previous)));
          try {
            let delay = next - performance.now();
            for (;;) {
              if (delay > 15000) throw Error("Site paused");
              if (delay > 0) await wait(Math.ceil(delay));
              await verify();
              const [entry, provider] = await Promise.all([
                ensureSite(c.site),
                group ? ensureProvider(group.name) : Promise.resolve(undefined),
              ]);
              entry.clear = Math.max(entry.clear, c.pacing.clearChallenge);
              if (
                entry.pendingPostChallenges &&
                [...entry.pendingPostChallenges].some(
                  (p) => c.pacing.clearChallenge <= p.clear,
                )
              )
                throw Error("Site paused");
              const now = Date.now();
              const leaseId = ownPrefix + randomUUID();
              // After a hold one request finds out whether the site answers.
              const probing = (entry.refusals ?? 0) >= REFUSALS;
              const pacing = probing
                ? { ...c.pacing, concurrency: 1 }
                : c.pacing;
              const decide = (state?: State) =>
                permit(state, pacing, now, leaseId, c.leaseMs);
              // Save the count before granting, so a crash cannot forget it.
              // The grant itself is decided afterwards: a cooldown or a
              // challenge can arrive during the call.
              // ponytail: a request stopped that way can still use up one of the
              // day's quota; add a refund to SitePacer/sync if that matters.
              // The largest number means no cap. Saving takes 150 ms or more on
              // a busy node, and the site's next request waits for it.
              if (
                (c.pacing.dailyCap ?? Infinity) < Number.MAX_SAFE_INTEGER &&
                !(provider && provider.next > now)
              ) {
                const { state, id } = decide(structuredClone(entry.state));
                if (id) {
                  // The gap can change meanwhile, and this one would undo it.
                  await syncState(c.site, state, entry.clear, {
                    gap: undefined,
                  });
                  // Past midnight it has to be counted for the new day.
                  if (state.day !== Math.floor(Date.now() / 86400000)) {
                    delay = 0;
                    continue;
                  }
                }
              }
              if (
                entry.pendingPostChallenges &&
                [...entry.pendingPostChallenges].some(
                  (p) => c.pacing.clearChallenge <= p.clear,
                )
              )
                throw Error("Site paused");
              if (provider && provider.next > now) {
                delay = provider.next - now;
                continue;
              }
              const { state, ...decision } = decide(entry.state);
              entry.state = state;
              if (decision.id) {
                const gap = decision.gap ?? c.pacing.minGapMs;
                if (provider) provider.next = now + gap;
                next = performance.now() + gap;
                this.blocked = false;
                held.add(decision.id);
                return decision.id;
              }
              // Waiting for that request would hold up the provider's other sites.
              if (
                decision.blocked ||
                (probing && Object.keys(state.leases).length)
              )
                throw Error("Site paused");
              delay = decision.wait ?? Infinity;
            }
          } finally {
            turn.resolve(next);
          }
        },
        async release(id, answer, retryAfter) {
          let status = answer === "refused" ? 500 : answer;
          if (status === 429 || (status === 503 && retryAfter))
            this.blocked = true;
          held.delete(id);
          const entry = sites.get(c.site);
          if (!entry?.state?.leases[id]) return;
          const now = Date.now();
          if (!entry.outdated?.delete(id)) {
            if (status >= 200 && status < 400) entry.refusals = 0;
            if (answer === "refused") {
              entry.refusals = (entry.refusals ?? 0) + 1;
              const extra = entry.refusals - REFUSALS;
              if (extra >= 0) {
                const seconds = Math.min(14400, 900 * 2 ** extra);
                status = 403;
                retryAfter = String(seconds);
                entry.outdated = new Set(Object.keys(entry.state.leases));
                console.warn(
                  `${c.site} refuses this node (HTTP 403): on hold for ${seconds / 60} minutes`,
                );
              }
            }
          }
          const group = c.pacing.group?.name;
          const until = cooldown(status, now, retryAfter);
          report(entry.state, id, status, now, retryAfter);
          if (until > now) {
            // What the CLI met says nothing about the provider's other sites.
            if (group && answer !== "refused") {
              const provider = providers.get(group);
              if (provider) provider.next = Math.max(provider.next, until);
              const pending = (entry.pendingGroups ??= new Map());
              pending.set(group, Math.max(pending.get(group) ?? 0, until));
            }
            await flushSite(c.site, entry);
          }
        },
        async challenge() {
          this.blocked = true;
          let entry = sites.get(c.site);
          // The site met by an admitted request is on hold, even if the county
          // was cleared or moved since. Later reports have to fit its settings.
          if (entry?.state && held.size) {
            const { state, clear } = entry;
            state.challengedAt = Math.max(state.challengedAt ?? 0, clear);
            entry.pendingChallenge = Math.max(
              entry.pendingChallenge ?? -Infinity,
              state.challengedAt,
            );
            return flushSite(c.site, entry);
          }
          const clear = c.pacing.clearChallenge;
          if (!entry) {
            entry = { hydratedAt: 0, clear: 0 };
            sites.set(c.site, entry);
          }
          const pending: PendingPostChallenge = {
            county: c.county,
            sourceId: c.sourceId,
            clear,
          };
          // Hold locally while recording so another gate cannot slip through on
          // a transient Restate failure; release only on explicit stale reject.
          (entry.pendingPostChallenges ??= new Set()).add(pending);
          const accepted = await pacerCall<boolean>(
            ingress,
            `SitePacer/${c.site}/challenge`,
            pending,
          );
          entry.pendingPostChallenges.delete(pending);
          if (!accepted) throw Error("Challenge could not be recorded");
          entry.state ??= { leases: {}, next: 0, day: 0, count: 0 };
          const { challengedAt = 0 } = entry.state;
          entry.state.challengedAt = Math.max(challengedAt, clear);
        },
      };
    },
    async close() {
      const results = await Promise.allSettled(
        [...sites.entries()].map(([site, entry]) =>
          flushSite(site, entry, 3_000),
        ),
      );
      const errors = results.flatMap((res) =>
        res.status === "rejected" ? [res.reason] : [],
      );
      if (errors.length)
        throw new AggregateError(errors, "Failed to flush pacer state");
    },
  };
}
