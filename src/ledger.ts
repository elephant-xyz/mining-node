import * as r from "@restatedev/restate-sdk";
import type { Row } from "./archive.ts";
import type { BatchResult } from "./batch.ts";

const batchSize = 64;

// Issue reads together, then let a single await drive the Restate context.
async function readMany<T>(ctx: r.ObjectSharedContext, keys: string[]) {
  const reads = keys.map((key) => ctx.get<T>(key));
  const values: T[] = [];
  for (const read of reads) {
    const value = await read;
    if (value === null) throw new r.TerminalError("Missing queue entry");
    values.push(value);
  }
  return values;
}
async function batchIds(
  ctx: r.ObjectSharedContext,
  lane: Lane,
  head: number,
  size: number,
) {
  const keys = Array.from({ length: size }, (_, i) => lane + ":" + (head + i));
  return readMany<string>(ctx, keys);
}

export type Lane = "recent" | "history" | "recovery";
export type Outcome = "stored" | "transient" | "missing" | "blocked";
type Pending = { row: Row; attempt: number; due?: number; reason?: Outcome };
type Counts = {
  stored: number;
  skipped: number;
  audit?: number;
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
        const count = (await ctx.get<Counts>("counts"))?.[lane];
        if (!count) return null;
        // Avoid rechecking a full lookahead on every download in a run of new rows.
        const limit = (await ctx.get<boolean>("single:" + lane))
          ? 1
          : batchSize;
        const ids = await batchIds(ctx, lane, head, Math.min(count, limit));
        const items = await readMany<Pending>(ctx, ids);
        return { head, rows: items.map((item) => item.row) };
      },
    ),
    finish: r.handlers.object.exclusive(
      { ingressPrivate: true },
      async (
        ctx: r.ObjectContext,
        {
          lane,
          head,
          skipped,
          audit = [],
          result,
          retryMs,
        }: BatchResult & { lane: Lane; head: number; retryMs: number },
      ): Promise<void> => {
        const size = skipped + (result ? 1 : 0);
        const flagged = new Set(audit);
        const counts = (await ctx.get<Counts>("counts"))!;
        if (
          head !== ((await ctx.get<number>(lane)) ?? 0) ||
          !Number.isInteger(skipped) ||
          skipped < 0 ||
          flagged.size !== audit.length ||
          audit.some((i) => !Number.isInteger(i) || i < 0 || i >= skipped) ||
          !size ||
          size > Math.min(batchSize, counts[lane])
        )
          throw new r.TerminalError("Invalid or stale ledger batch");
        const ids = await batchIds(ctx, lane, head, size);
        for (const [i, id] of ids.entries()) {
          ctx.clear(lane + ":" + (head + i));
          if (i < skipped || result === "stored")
            ctx.set(id, flagged.has(i) ? "audit" : "stored");
        }
        ctx.set("single:" + lane, skipped === 0);
        ctx.set(lane, head + size);
        counts[lane] -= size;
        counts.stored += skipped + (result === "stored" ? 1 : 0);
        counts.skipped = (counts.skipped ?? 0) + skipped;
        counts.audit = (counts.audit ?? 0) + audit.length;
        if (result && result !== "stored") {
          const id = ids[skipped];
          const pending = (await ctx.get<Pending>(id))!;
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
        typeof item === "string" ||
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
