import assert from "node:assert/strict";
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
