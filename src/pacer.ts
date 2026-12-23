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
  const gap = (state.gap ??= p.minGapMs);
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
};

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
        leaseMs: Math.max(300000, source.timeoutMs + 120000),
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
    leaseMs: c.prepare
      ? Math.max(300000, c.prepare.timeoutMs + 120000)
      : undefined,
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

const DEFAULT_REFRESH_MS = 2_000;
const DAILY_SYNC_EVERY = 25;
const DAILY_SYNC_MS = 30_000;

type LocalSiteEntry = {
  state?: State;
  hydratedAt: number;
  unsyncedDaily: number;
  lastDailySyncAt: number;
  clear: number;
};

/**
 * In-process site pacer that runs the same pure `permit()` / `report()` state
 * machine in memory on the happy path and writes through to Restate `SitePacer`
 * only for durable transitions (challenges, 403/429/503 cooldowns, and periodic
 * `dailyCap` checkpoints).
 */
export function createLocalPacer(
  ingress: string,
  starts: Map<string, Promise<number>>,
  options?: { refreshMs?: number },
) {
  const refreshMs = options?.refreshMs ?? DEFAULT_REFRESH_MS;
  const ownPrefix = `lp-${randomUUID().slice(0, 8)}-`;
  const sites = new Map<string, LocalSiteEntry>();
  const providers = new Map<string, { next: number; hydratedAt: number }>();
  const inflight = new Map<string, Promise<void>>();

  async function post<T>(
    site: string,
    method: string,
    body: object,
    timeoutMs = 10_000,
  ): Promise<T> {
    const res = await fetch(`${ingress}/SitePacer/${site}/${method}`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(timeoutMs),
    });
    if (!res.ok) throw Error("Pacer unavailable");
    return res.json();
  }

  async function readStatus<T>(path: string): Promise<T | null> {
    const res = await fetch(`${ingress}/${path}`, {
      signal: AbortSignal.timeout(10_000),
    });
    if (!res.ok) throw Error("Pacer unavailable");
    return res.json();
  }

  function mergeSite(entry: LocalSiteEntry, remote: State | null, now: number) {
    if (!remote) return;
    if (!entry.state) {
      entry.state = {
        ...remote,
        leases: { ...remote.leases },
        ...(remote.groups ? { groups: { ...remote.groups } } : {}),
      };
      return;
    }
    const local = entry.state;
    local.next = Math.max(local.next, remote.next);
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
    for (const [leaseId, exp] of Object.entries(remote.leases)) {
      if (exp > now && !leaseId.startsWith(ownPrefix))
        local.leases[leaseId] = Math.max(local.leases[leaseId] ?? 0, exp);
    }
  }

  function ensureSite(site: string): Promise<LocalSiteEntry> {
    let entry = sites.get(site);
    if (!entry) {
      entry = { hydratedAt: 0, unsyncedDaily: 0, lastDailySyncAt: 0, clear: 0 };
      sites.set(site, entry);
    }
    const now = Date.now();
    if (entry.hydratedAt && now - entry.hydratedAt < refreshMs)
      return Promise.resolve(entry);
    const key = `site:${site}`;
    let pending = inflight.get(key);
    if (!pending) {
      pending = (async () => {
        const remote = await readStatus<State>(`SitePacer/${site}/status`);
        mergeSite(entry, remote, Date.now());
        entry.hydratedAt = Date.now();
      })().finally(() => inflight.delete(key));
      inflight.set(key, pending);
    }
    return pending.then(() => entry);
  }

  function ensureProvider(
    group: string,
  ): Promise<{ next: number; hydratedAt: number }> {
    let entry = providers.get(group);
    if (!entry) {
      entry = { next: 0, hydratedAt: 0 };
      providers.set(group, entry);
    }
    const now = Date.now();
    if (entry.hydratedAt && now - entry.hydratedAt < refreshMs)
      return Promise.resolve(entry);
    const key = `group:${group}`;
    let pending = inflight.get(key);
    if (!pending) {
      pending = (async () => {
        const remote = await readStatus<number>(
          `ProviderPacer/${group}/status`,
        );
        if (typeof remote === "number")
          entry.next = Math.max(entry.next, remote);
        entry.hydratedAt = Date.now();
      })().finally(() => inflight.delete(key));
      inflight.set(key, pending);
    }
    return pending.then(() => entry);
  }

  async function syncSite(
    site: string,
    entry: LocalSiteEntry,
    extra?: Partial<PacerSync>,
    timeoutMs = 10_000,
  ) {
    const state = entry.state;
    if (!state) return;
    await post(
      site,
      "sync",
      {
        next: state.next,
        gap: state.gap,
        day: state.day,
        count: state.count,
        clear: entry.clear,
        ...extra,
      },
      timeoutMs,
    );
    entry.unsyncedDaily = 0;
    entry.lastDailySyncAt = Date.now();
  }

  return {
    gate(
      c: PacingTarget,
      verify: () => Promise<void>,
    ): Gate & { blocked: boolean } {
      const payload = { county: c.county, sourceId: c.sourceId };
      let current: string | undefined;
      return {
        blocked: false,
        async acquire() {
          this.blocked = true;
          const group = c.pacing.group;
          const key = group ? "group:" + group.name : c.site;
          const previous = starts.get(key);
          const turn = Promise.withResolvers<number>();
          starts.set(key, turn.promise);
          let next = (await previous) ?? 0;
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
              const now = Date.now();
              if (
                entry.state?.challengedAt !== undefined &&
                c.pacing.clearChallenge <= entry.state.challengedAt
              )
                throw Error("Site paused");
              if (provider && provider.next > now) {
                delay = provider.next - now;
                continue;
              }
              const leaseId = ownPrefix + randomUUID();
              const { state, ...decision } = permit(
                entry.state,
                c.pacing,
                now,
                leaseId,
                c.leaseMs,
              );
              entry.state = state;
              if (decision.id) {
                if (provider && group) {
                  provider.next = now + (decision.gap ?? c.pacing.minGapMs);
                  (state.groups ??= {})[decision.id] = group.name;
                }
                if (c.pacing.dailyCap !== undefined) {
                  entry.unsyncedDaily++;
                  if (
                    entry.unsyncedDaily >= DAILY_SYNC_EVERY ||
                    (entry.lastDailySyncAt > 0 &&
                      now - entry.lastDailySyncAt >= DAILY_SYNC_MS)
                  )
                    await syncSite(c.site, entry);
                }
                next = performance.now() + (decision.gap ?? c.pacing.minGapMs);
                current = decision.id;
                this.blocked = false;
                return current;
              }
              if (decision.blocked) throw Error("Site paused");
              delay = decision.wait ?? Infinity;
            }
          } finally {
            turn.resolve(next);
          }
        },
        async release(id, status, retryAfter) {
          if (status === 429 || (status === 503 && retryAfter))
            this.blocked = true;
          if (current === id) current = undefined;
          const entry = sites.get(c.site);
          if (!entry?.state?.leases[id]) return;
          const now = Date.now();
          const group = entry.state.groups?.[id];
          const until = cooldown(status, now, retryAfter);
          report(entry.state, id, status, now, retryAfter);
          if (until > now) {
            if (group) {
              const provider = providers.get(group);
              if (provider) provider.next = Math.max(provider.next, until);
            }
            await syncSite(
              c.site,
              entry,
              group ? { group, groupUntil: until } : undefined,
            );
          }
        },
        async challenge() {
          this.blocked = true;
          const entry = sites.get(c.site);
          if (entry) {
            const clear = Math.max(entry.clear, c.pacing.clearChallenge);
            entry.clear = clear;
            entry.state ??= {
              leases: {},
              next: 0,
              day: Math.floor(Date.now() / 86400000),
              count: 0,
            };
            entry.state.challengedAt = Math.max(
              entry.state.challengedAt ?? -Infinity,
              clear,
            );
          }
          if (
            !(await post(c.site, "challenge", {
              ...payload,
              clear: c.pacing.clearChallenge,
            }))
          )
            throw Error("Challenge could not be recorded");
        },
      };
    },
    async close() {
      await Promise.allSettled(
        [...sites.entries()]
          .filter(([, entry]) => entry.unsyncedDaily > 0)
          .map(([site, entry]) => syncSite(site, entry, undefined, 3_000)),
      );
    },
  };
}

export function requestGate(
  ingress: string,
  c: PacingTarget,
  verify: () => Promise<void>,
  starts: Map<string, Promise<number>>,
): Gate & { blocked: boolean } {
  const payload = { county: c.county, sourceId: c.sourceId };
  async function post<T>(method: string, body: object): Promise<T> {
    const res = await fetch(ingress + "/SitePacer/" + c.site + "/" + method, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(10000),
    });
    if (!res.ok) throw Error("Pacer unavailable");
    return res.json();
  }
  let current: string | undefined;
  return {
    blocked: false,
    async acquire() {
      this.blocked = true;
      // A late permit response can compress the gap between actual starts.
      // Queue only admission for this site. Downloads still run in parallel.
      const group = c.pacing.group;
      const key = group ? "group:" + group.name : c.site;
      const previous = starts.get(key);
      const turn = Promise.withResolvers<number>();
      starts.set(key, turn.promise);
      let next = (await previous) ?? 0;
      try {
        let delay = next - performance.now();
        for (;;) {
          if (delay > 15000) throw Error("Site paused");
          if (delay > 0) await wait(Math.ceil(delay));
          await verify();
          const decision = await post<{
            id?: string;
            wait?: number;
            gap?: number;
          }>("acquire", payload);
          if (decision.id) {
            next = performance.now() + (decision.gap ?? c.pacing.minGapMs);
            current = decision.id;
            this.blocked = false;
            return current;
          }
          delay = decision.wait ?? Infinity;
        }
      } finally {
        turn.resolve(next);
      }
    },
    async release(id, status, retryAfter) {
      if (status === 429 || (status === 503 && retryAfter)) this.blocked = true;
      if (current === id) current = undefined;
      await post("release", { id, status, retryAfter });
    },
    async challenge() {
      this.blocked = true;
      if (
        !(await post(
          "challenge",
          current
            ? { id: current }
            : { ...payload, clear: c.pacing.clearChallenge },
        ))
      )
        throw Error("Challenge could not be recorded");
    },
  };
}
