import type { County } from "./config.ts";
type State = {
  leases: Record<string, number>;
  next: number;
  challengedAt?: number;
  day: number;
  count: number;
};
export function permit(
  s: State | undefined,
  p: County["pacing"],
  now: number,
  id: string,
): { state: State; id?: string; wait?: number; blocked?: boolean } {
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
    if (expires <= now) delete state.leases[key];
  if (state.next > now) return { state, wait: state.next - now };
  if (state.count >= p.dailyCap)
    return { state, wait: (day + 1) * 86400000 - now };
  const leases = Object.values(state.leases);
  if (leases.length >= p.concurrency)
    return { state, wait: Math.min(...leases) - now };
  state.count++;
  state.next = Math.max(
    now + p.minGapMs,
    state.count >= p.dailyCap ? (day + 1) * 86400000 : 0,
  );
  state.leases[id] = now + 300_000;
  return { state, id };
}
export function report(s: State, id: string, status: number, now: number) {
  if (s.leases[id] && [403, 429].includes(status))
    s.next = Math.max(s.next, now + 900000);
  delete s.leases[id];
  return s;
}

import * as r from "@restatedev/restate-sdk";
import { setTimeout as wait } from "node:timers/promises";
import type { Config } from "./config.ts";
import type { Gate } from "./runner.ts";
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
        );
        ctx.set("site", state);
        ctx.set("clear", c.pacing.clearChallenge);
        return decision;
      },
      release: async (
        ctx: r.ObjectContext,
        { id, status }: { id: string; status: number },
      ) => {
        const state = await ctx.get<State>("site");
        if (state)
          ctx.set("site", report(state, id, status, await ctx.date.now()));
        return true;
      },
      challenge: async (ctx: r.ObjectContext, { id }: { id: string }) => {
        const state = await ctx.get<State>("site");
        if (!state?.leases[id]) return false;
        state.challengedAt = (await ctx.get<number>("clear")) ?? 0;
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
      const previous = starts.get(c.site);
      const turn = Promise.withResolvers<number>();
      starts.set(c.site, turn.promise);
      let next = (await previous) ?? 0;
      try {
        const remaining = next - performance.now();
        if (remaining > 15000) throw Error("Site paused");
        if (remaining > 0) await wait(Math.ceil(remaining));
        for (;;) {
          await verify();
          const decision = await post<{ id?: string; wait?: number }>(
            "acquire",
            { county: c.county },
          );
          if (decision.id) {
            next = performance.now() + c.pacing.minGapMs;
            current = decision.id;
            this.blocked = false;
            return current;
          }
          if (!decision.wait || decision.wait > 15000)
            throw Error("Site paused");
          await wait(decision.wait);
        }
      } finally {
        turn.resolve(next);
      }
    },
    async release(id, status) {
      if (status === 429) this.blocked = true;
      await post("release", { id, status });
    },
    async challenge() {
      this.blocked = true;
      if (!(await post("challenge", { id: current })))
        throw Error("Challenge could not be recorded");
    },
  };
}
