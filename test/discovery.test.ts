import { test } from "node:test";
import assert from "node:assert/strict";
import type { Workflow, WorkflowContext } from "@restatedev/restate-sdk";
import { createArchive, type Row } from "../src/archive.ts";
import { createRunner } from "../src/runner.ts";
import { discover } from "../src/discovery.ts";
import type { County } from "../src/config.ts";

test("batch a saved index once per run and preserve the original dates on recovery", async (t) => {
  const index = "indexes/demo/full/20261031-20261102.jsonl";
  const date = "2026-11-01";
  const archive = createArchive({ provider: "filesystem", root: "/unused" });
  const c = {
    county: "demo",
    state: "FL",
    docTypes: ["MTG"],
    backfill: { startFrom: "2026-11-02", through: "2026-10-31" },
  } as County;
  const body = Buffer.from(
    Array.from({ length: 201 }, (_, i) =>
      JSON.stringify({
        county: "demo",
        state: "FL",
        instrumentNumber: String(i),
        requestIdentifier: "demo-or:" + i,
        recordDate: i === 0 ? "2026-10-31" : i === 200 ? "2026-11-02" : date,
      }),
    ).join("\n"),
  );
  const read = t.mock.method(archive, "get", async (key: string) => {
    assert.equal(key, index);
    return body;
  });
  const service = discover(
    archive,
    createRunner(),
    () => {
      throw Error("no portal calls");
    },
    async () => {},
  );
  const sizes: number[] = [];
  const ctx = {
    run: async (_: string, fn: () => unknown) => fn(),
    objectClient: () => ({
      enqueue: async ({ rows }: { rows: Row[] }) => sizes.push(rows.length),
    }),
  } as unknown as WorkflowContext;
  const { workflow } = service as unknown as {
    workflow: Workflow<typeof service>;
  };
  const result = await workflow.run(ctx, {
    c,
    slice: { index, date },
    lane: "history",
  });
  assert.deepEqual(result.gaps, []);
  assert.deepEqual(sizes, [100, 100, 1]);
  assert.equal(read.mock.callCount(), 1);

  // The operator removed backfill before a one-day cached gap retried.
  sizes.length = 0;
  const replay = await workflow.run(ctx, {
    c: { ...c, backfill: undefined },
    slice: { index, date, from: date },
    lane: "recovery",
  });
  assert.deepEqual(replay.gaps, []);
  assert.deepEqual(sizes, [99, 100]);
});

test("count all portal results before a package selects closing deeds, then verify the selected index", async (t) => {
  const archive = createArchive({ provider: "filesystem", root: "/unused" });
  let written: Buffer = Buffer.alloc(0);
  t.mock.method(archive, "put", async (_: string, data: Buffer) => {
    written = data;
    return true;
  });
  t.mock.method(archive, "get", async () => written);
  const c = { county: "demo", state: "TX", docTypes: ["DT"] } as County;
  const date = "2026-12-01";
  const rows = [
    {
      state: "TX",
      county: "demo",
      instrumentNumber: "1",
      requestIdentifier: "demo:1",
      recordDate: date,
    },
  ];
  const runner = createRunner();
  let listedCount = 3;
  let portalTotal: number | null = 3;
  t.mock.method(runner, "list", async () => ({
    rows,
    portalTotal,
    listedCount,
    truncated: false,
  }));
  const service = discover(
    archive,
    runner,
    () => ({
      blocked: false,
      async acquire() {
        return "";
      },
      async challenge() {},
      async release() {},
    }),
    async () => {},
  );
  const ctx = {
    key: "demo",
    run: async (_: string, fn: () => unknown) => fn(),
    objectClient: () => ({ enqueue: async () => {} }),
  } as unknown as WorkflowContext;
  const { workflow } = service as unknown as {
    workflow: Workflow<typeof service>;
  };
  const run = () => workflow.run(ctx, { c, slice: { date }, lane: "recent" });
  assert.equal((await run()).verified, true);
  assert.deepEqual(JSON.parse(written.toString()), rows[0]);
  for (const [count, total] of [
    [1, 3],
    [0, 0],
    [2.5, 2.5],
    [3, null],
  ] as const) {
    listedCount = count;
    portalTotal = total;
    assert.deepEqual((await run()).gaps, ["count mismatch"]);
  }
});
