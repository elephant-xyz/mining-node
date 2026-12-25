import assert from "node:assert/strict";
import { test } from "node:test";
import { compared, dayOf, pageOf } from "../src/tv/numbers.ts";

test("counties that do not fit take turns on pages of about one length", () => {
  const items = Array.from({ length: 17 }, (_, i) => i);
  const pages = [0, 1, 2, 3].map((turn) => pageOf(items, 8, turn).items);
  assert.deepEqual(
    pages.map((p) => p.length),
    [6, 6, 5, 6],
  );
  assert.deepEqual(pages.slice(0, 3).flat(), items);
  assert.deepEqual(pageOf(items, 20, 7).items, items);
  // No room at all, or nothing to show.
  assert.deepEqual(pageOf(items, 0, 3).items, [3]);
  assert.deepEqual(pageOf([], 8, 3).items, []);
});

test("the average of a day counts only the time that is known", () => {
  const minutes = 30;
  const half = (value: number | null) => Array(24).fill(value);
  const history = {
    from: 0,
    step: minutes * 60_000,
    series: [
      { key: "done", values: [...half(null), ...half(60)] },
      { key: "rejected", values: [...half(null), ...half(30)] },
      { key: "prepare", values: Array(48).fill(1000) },
    ],
  };
  const { hours, usual } = dayOf(history, ["done", "rejected"]);
  assert.equal(usual, 3);
  assert.deepEqual(hours, [...Array(12).fill(null), ...Array(12).fill(180)]);
  assert.equal(dayOf({ ...history, series: [] }, ["done"]).usual, null);

  assert.equal(compared(6.6, usual), "2.2× the 24 h average");
  assert.equal(compared(1.5, usual), "50% below 24 h average");
  assert.equal(compared(3.1, usual), "At the 24 h average");
  assert.equal(compared(null, usual), "");
  assert.equal(compared(3, null), "");
});
