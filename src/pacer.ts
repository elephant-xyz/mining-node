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
// Each success shortens the gap a little; a rate limit doubles it.
const floor = 250;
const ceiling = 60000;
function adapt(gap: number, status: number) {
  if ([403, 429, 503].includes(status)) return Math.min(ceiling, gap * 2);
  if (status >= 400) return gap;
  return Math.max(Math.min(floor, gap), Math.round(gap * 0.98));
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
  if (state.count >= p.dailyCap)
    return { state, wait: (day + 1) * 86400000 - now };
  const leases = Object.values(state.leases);
  if (leases.length >= p.concurrency)
    return { state, wait: Math.min(...leases) - now };
  state.count++;
  const gap = (state.gap ??= p.minGapMs);
  state.next = Math.max(
    now + gap,
    state.count >= p.dailyCap ? (day + 1) * 86400000 : 0,
  );
  state.leases[id] = now + leaseMs;
  return { state, id, gap };
}
function cooldown(status: number, now: number, retryAfter?: string) {
  if (![403, 429, 503].includes(status)) return 0;
  const raw = retryAfter?.trim() ?? "";
  const until = /^\d+$/.test(raw) ? now + Number(raw) * 1000 : Date.parse(raw);
  return Math.max(
    status === 503 ? 0 : now + 900000,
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

import * as r from "@restatedev/restate-sdk";
import { setTimeout as wait } from "node:timers/promises";
import type { Config } from "./config.ts";
import type { Gate } from "./runner.ts";
// A provider can throttle several independent clerk sites together.
// Never share their challenge clearances, ownership, or daily accounting.
export const providerPacer = r.object({
  name: "ProviderPacer",
  options: { ingressPrivate: true },
  handlers: {
    reserve: async (ctx: r.ObjectContext, gap: number) => {
      const now = await ctx.date.now();
      const next = (await ctx.get<number>("next")) ?? 0;
      if (next > now) return next - now;
      ctx.set("next", now + gap);
      return 0;
    },
    extend: async (ctx: r.ObjectContext, until: number) => {
      ctx.set("next", Math.max(until, (await ctx.get<number>("next")) ?? 0));
    },
    status: r.handlers.object.shared(async (ctx: r.ObjectSharedContext) =>
      ctx.get<number>("next"),
    ),
  },
});
export function sitePacer(load: () => Promise<Config>) {
  return r.object({
    name: "SitePacer",
    handlers: {
      acquire: async (ctx: r.ObjectContext, { county }: { county: string }) => {
        const c = await ctx.run("policy", async () => {
          const cfg = await load().catch(() => null);
          return cfg?.counties[county] ?? null;
        });
        if (!c?.enabled || c.site !== ctx.key) return { blocked: true };
        const { state, ...decision } = permit(
          (await ctx.get<State>("site")) ?? undefined,
          c.pacing,
          await ctx.date.now(),
          ctx.rand.uuidv4(),
          c.prepare
            ? Math.max(300000, c.prepare.timeoutMs + 120000)
            : undefined,
        );
        const group = c.pacing.group;
        if (decision.id && group) {
          const delay = await ctx
            .objectClient(providerPacer, group.name)
            .reserve(decision.gap ?? c.pacing.minGapMs);
          if (delay) return { wait: delay };
          (state.groups ??= {})[decision.id] = group.name;
        }
        ctx.set("site", state);
        ctx.set("clear", c.pacing.clearChallenge);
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
        request: { id: string } | { county: string; clear: number },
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
          const c = await ctx.run(
            "policy",
            async () => (await load()).counties[request.county] ?? null,
          );
          if (
            c?.site !== ctx.key ||
            request.clear !== c.pacing.clearChallenge ||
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
      status: r.handlers.object.shared(async (ctx: r.ObjectSharedContext) =>
        ctx.get<State>("site"),
      ),
    },
  });
}

export function requestGate(
  ingress: string,
  c: County,
  verify: () => Promise<void>,
  starts: Map<string, Promise<number>>,
): Gate & { blocked: boolean } {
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
          }>("acquire", { county: c.county });
          if (decision.id) {
            next = performance.now() + (decision.gap ?? c.pacing.minGapMs);
            current = decision.id;
            this.blocked = false;
            return current;
          }
          delay = decision.wait || Infinity;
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
            : { county: c.county, clear: c.pacing.clearChallenge },
        ))
      )
        throw Error("Challenge could not be recorded");
    },
  };
}
