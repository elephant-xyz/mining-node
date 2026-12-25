import assert from "node:assert/strict";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { mkdtempSync, rmSync } from "node:fs";
import { test } from "node:test";
import { HOUR, MINUTE, openHistory } from "../server/history.ts";

test("adds flows up, averages gauges and keeps gaps apart from silence", () => {
  const store = openHistory(":memory:");
  const now = Date.now();
  const at = now - (now % MINUTE) - 10 * MINUTE;
  store.add([
    { metric: "done", county: "a", part: "x", value: 3, at },
    { metric: "done", county: "a", part: "x", value: 4, at },
    { metric: "done", county: "b", part: "x", value: 5, at: at + MINUTE },
    { metric: "memory", part: "cli", value: 10, at },
    { metric: "memory", part: "cli", value: 20, at },
    { metric: "memory", part: "node", value: 1, at },
  ]);
  const ask = (metrics: ["done"] | ["memory"], by: "metric" | "county") =>
    store.ask({ metrics, by, from: at, to: at + 2 * MINUTE });
  assert.deepEqual(ask(["done"], "county").series, [
    { key: "a", values: [7, 0, 0] },
    { key: "b", values: [0, 5, 0] },
  ]);
  assert.deepEqual(ask(["memory"], "metric").series, [
    { key: "memory", values: [16, null, null] },
  ]);
  // Longer ranges join many minutes into one point.
  const five = Math.floor(at / (5 * MINUTE)) * 5 * MINUTE;
  const wide = openHistory(":memory:");
  wide.add(
    [0, 1, 2, 3, 4].map((i) => ({
      metric: "done",
      value: 1,
      at: five + i * MINUTE,
    })),
  );
  const day = { metrics: ["done" as const], by: "metric" as const };
  const joined = wide.ask({ ...day, from: five, to: five + 24 * HOUR });
  assert.equal(joined.step, 5 * MINUTE);
  assert.equal(joined.series[0]!.values[0], 5);
  // Older than two days: only the hours are left.
  const old = now - (now % HOUR) - 72 * HOUR;
  store.add([{ metric: "done", county: "a", value: 9, at: old + MINUTE }]);
  const long = store.ask({
    metrics: ["done"],
    by: "metric",
    from: old,
    to: old + HOUR,
  });
  assert.equal(long.step, HOUR);
  assert.deepEqual(long.series[0]!.values, [9, 0]);
});

test("points and how far they go are stored together or not at all", () => {
  const store = openHistory(":memory:");
  const ask = () =>
    store.ask({
      metrics: ["done"],
      by: "metric",
      from: Date.now() - HOUR,
      to: Date.now(),
    }).series;
  // A value SQLite cannot take stands for any failure on the way.
  const bad = { metric: "done", value: {} as number } as const;
  const good = { metric: "done", value: 2 } as const;
  const note = { key: "mark", value: "1" };
  assert.throws(() => store.add([good, bad], note));
  assert.throws(() => store.finish([event], () => [good, bad]));
  assert.deepEqual([ask(), store.note("mark")], [[], null]);
  assert.deepEqual(store.finished(0), []);
  store.add([good], note);
  store.finish([event], () => [good]);
  store.finish([event], () => [good]);
  assert.equal(
    ask()[0]!.values.reduce<number>((a, b) => a + (b ?? 0), 0),
    4,
  );
  assert.equal(store.note("mark"), "1");
});
const event = {
  kind: "built" as const,
  id: "pinal.county",
  cid: "bafy",
  at: Date.now(),
  records: 1,
  bytes: 1,
  ms: 1,
  url: null,
};

test("hours older than the page can show are dropped", (t) => {
  const folder = mkdtempSync(join(tmpdir(), "history-"));
  t.after(() => rmSync(folder, { recursive: true }));
  const now = Date.now();
  const file = join(folder, "history.db");
  let store = openHistory(file);
  const day = (n: number) => now - n * 24 * HOUR;
  store.add([
    { metric: "done", value: 1, at: day(500) },
    { metric: "done", value: 1, at: day(300) },
  ]);
  store.close();
  store = openHistory(file);
  assert.equal(store.since(["done"]), day(300) - (day(300) % HOUR));
  store.close();
});
