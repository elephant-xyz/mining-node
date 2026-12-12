import * as r from "@restatedev/restate-sdk";
import type { Row } from "./archive.ts";

export type Lane = "recent" | "history" | "recovery";
export type Outcome =
  | "stored"
  | "skipped"
  | "transient"
  | "missing"
  | "blocked";
type Pending = { row: Row; attempt: number; due?: number; reason?: Outcome };
type Counts = {
  stored: number;
  skipped: number;
  delayed: number;
  review: number;
  recent: number;
  history: number;
  recovery: number;
};
const empty = (): Counts => ({
  stored: 0,
  skipped: 0,
  delayed: 0,
  review: 0,
  recent: 0,
  history: 0,
  recovery: 0,
});

async function append(
  ctx: r.ObjectContext,
  lane: Lane,
  id: string,
  counts: Counts,
) {
  const head = (await ctx.get<number>(lane)) ?? 0;
  ctx.set(lane + ":" + (head + counts[lane]++), id);
}
export const ledger = r.object({
  name: "DocumentLedger",
  options: { state: { preload: ["counts", "history", "recent", "recovery"] } },
  handlers: {
    enqueue: r.handlers.object.exclusive(
      { ingressPrivate: true },
      async (
        ctx: r.ObjectContext,
        { rows, lane }: { rows: Row[]; lane: Lane },
      ) => {
        const counts = (await ctx.get<Counts>("counts")) ?? empty();
        for (const row of rows) {
          const id = "row:" + row.requestIdentifier;
          if ((await ctx.get(id)) !== null) continue;
          ctx.set(id, { row, attempt: 0 });
          await append(ctx, lane, id, counts);
        }
        ctx.set("counts", counts);
      },
    ),
    // Only the serialized county handler consumes this queue. It keeps the head
    // in place until the worker outcome and the acknowledgement are journaled.
    next: r.handlers.object.shared(
      { ingressPrivate: true },
      async (ctx: r.ObjectSharedContext, lane: Lane) => {
        const head = (await ctx.get<number>(lane)) ?? 0;
        const id = await ctx.get<string>(lane + ":" + head);
        return id ? ctx.get<Pending>(id) : null;
      },
    ),
    finish: r.handlers.object.exclusive(
      { ingressPrivate: true },
      async (
        ctx: r.ObjectContext,
        {
          lane,
          result,
          retryMs,
        }: { lane: Lane; result: Outcome; retryMs: number },
      ): Promise<void> => {
        const head = (await ctx.get<number>(lane)) ?? 0;
        const key = lane + ":" + head;
        const id = (await ctx.get<string>(key))!;
        const pending = (await ctx.get<Pending>(id))!;
        const counts = (await ctx.get<Counts>("counts"))!;
        ctx.clear(key);
        ctx.set(lane, head + 1);
        counts[lane]--;
        if (result === "stored" || result === "skipped") {
          if (result === "skipped") counts.skipped = (counts.skipped ?? 0) + 1;
          ctx.set(id, "stored");
          counts.stored++;
        } else {
          if (result !== "blocked") pending.attempt++;
          pending.reason = result;
          if (result === "transient" && pending.attempt >= 8) {
            counts.review++;
            delete pending.due;
          } else {
            const delay =
              result === "missing"
                ? 86400000
                : result === "blocked"
                  ? retryMs
                  : Math.min(3600000, retryMs * 2 ** (pending.attempt - 1));
            pending.due = (await ctx.date.now()) + delay;
            counts.delayed++;
            ctx
              .objectSendClient(ledger, ctx.key)
              .wake(id, r.rpc.sendOpts({ delay }));
          }
          ctx.set(id, pending);
        }
        ctx.set("counts", counts);
      },
    ),
    wake: r.handlers.object.exclusive(
      { ingressPrivate: true },
      async (ctx: r.ObjectContext, id: string) => {
        const counts = (await ctx.get<Counts>("counts"))!;
        counts.delayed--;
        await append(ctx, "recovery", id, counts);
        ctx.set("counts", counts);
      },
    ),
    retry: async (ctx: r.ObjectContext, requestIdentifier: string) => {
      const id = "row:" + requestIdentifier;
      const item = await ctx.get<Pending | "stored">(id);
      if (
        !item ||
        item === "stored" ||
        item.reason !== "transient" ||
        item.due !== undefined
      )
        return false;
      const counts = (await ctx.get<Counts>("counts"))!;
      counts.review--;
      ctx.set(id, { row: item.row, attempt: 0 });
      await append(ctx, "recovery", id, counts);
      ctx.set("counts", counts);
      return true;
    },
    status: r.handlers.object.shared(
      async (ctx: r.ObjectSharedContext) =>
        (await ctx.get<Counts>("counts")) ?? empty(),
    ),
    lookup: r.handlers.object.shared(
      async (ctx: r.ObjectSharedContext, id: string) =>
        ctx.get<Pending | string>("row:" + id),
    ),
  },
});
