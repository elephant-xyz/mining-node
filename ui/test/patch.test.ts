import assert from "node:assert/strict";
import { test } from "node:test";
import { apply, diff, share } from "../shared/patch.ts";

test("a patch turns the old value into the new one and keeps the rest", () => {
  const values: unknown[] = [
    undefined,
    null,
    0,
    "text",
    {},
    [],
    [[]],
    { list: [] },
    { list: {}, gone: null },
    { list: [1, null, { a: 1, b: [2] }], other: { x: 1 } },
    { list: [1, 5, { a: null, c: [] }], other: { x: 1 } },
    { list: [1, null], other: null },
    { list: { 0: 1 }, constructor: { x: 1 }, toString: null },
  ];
  for (const from of values)
    for (const to of values.slice(1)) {
      const patch = diff(from, structuredClone(to));
      if (patch === undefined) assert.deepEqual(from, to);
      else assert.deepEqual(apply(from, JSON.parse(JSON.stringify(patch))), to);
      assert.deepEqual(share(from, structuredClone(to)), to);
    }

  const old = { rows: [{ n: 1 }, { n: 2 }], same: { deep: [1] } };
  assert.deepEqual(diff(old, { ...old, rows: [{ n: 1 }, { n: 3 }] }), {
    rows: { 1: { n: 3 } },
  });
  // From a patch and from a whole value alike.
  for (const patch of [
    { rows: { 1: { n: 3 } } },
    [{ rows: [{ n: 1 }, { n: 3 }], same: { deep: [1] } }],
  ]) {
    const next = apply(old, patch) as typeof old;
    assert.equal(next.rows[1]!.n, 3);
    assert.equal(next.rows[0], old.rows[0]);
    assert.equal(next.same, old.same);
  }
  assert.equal(share(old, structuredClone(old)), old);
});
