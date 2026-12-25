import assert from "node:assert/strict";
import { test } from "node:test";
import type { County, PublishGroup, Source } from "../shared/contract.ts";
import { isDone, isMoving, sourceShare, summarize } from "../src/lib/county.ts";
import { roughly } from "../src/lib/format.ts";

test("a walk through dates counts the days behind it, and all at the end", () => {
  const share = (reached: string, complete: boolean) =>
    sourceShare({
      dates: { from: "2025-01-10", to: "2025-01-01", reached, failed: 0 },
      complete,
    } as Source);
  assert.equal(share("2025-01-05", false), 0.5);
  assert.equal(share("2025-01-01", true), 1);
});

test("a county is done when nothing is left to download or transform", () => {
  const county = (complete: boolean, waiting: number) =>
    ({
      sources: [{ complete }],
      joins: [],
      groups: [{ transform: { waiting, retrying: 0 } }],
    }) as unknown as County;
  assert.equal(isDone(county(true, 0)), true);
  assert.equal(isDone(county(true, 1)), false);
  assert.equal(isDone(county(false, 0)), false);
  // All is downloaded, and all of it has yet to be joined.
  const joins = [{ state: "running" }] as County["joins"];
  assert.equal(isDone({ ...county(true, 0), joins }), false);
  // Half of it is a list, the other half nobody can count.
  const some = [{ complete: true }, { complete: false, total: null }];
  const { prepareShare, prepareDone } = summarize(
    { sources: some, groups: [] } as unknown as County,
    [],
  );
  assert.deepEqual([prepareShare, prepareDone], [0.5, false]);
  // Its sources are not known yet.
  assert.equal(isDone({ ...county(true, 0), sources: [] }), false);
});

test("an estimate promises no minutes and no years", () => {
  const HOUR = 3_600_000;
  assert.deepEqual(
    [0.7, 5.4, 47, 61.2, 24 * 90, 24 * 4000].map((h) => roughly(h * HOUR)),
    ["42 min", "5 h", "1 d 23 h", "3 d", "90 d", "over a year"].map((s) =>
      s.replaceAll(/(\d) /g, "$1\u00a0"),
    ),
  );
});

test("a county ends with its last source, and nobody knows when one is unknown", () => {
  const end = (...sources: Partial<Source>[]) =>
    summarize({ sources, groups: [] } as unknown as County, []).prepareEtaAt;
  const done = { complete: true, etaAt: null };
  assert.equal(end({ etaAt: 5 }, { etaAt: 9 }, done), 9);
  assert.equal(end({ etaAt: 5 }, { etaAt: null }, done), null);
  assert.equal(end(done), null);
});

test("a failed group with a place in line is in line", () => {
  const group = (phase: PublishGroup["phase"], position: number | null) =>
    isMoving({ phase, position });
  assert.equal(group("failed", 3), true);
  assert.equal(group("failed", null), false);
  assert.equal(group("queued", null), true);
});

test("no stage seems ahead of the one before it", () => {
  const shares = (done: number, built: number | null, published: number) => {
    const transform = {
      done,
      skipped: 5,
      rejected: 5,
      invalid: 0,
      errored: 0,
      waiting: 40,
      retrying: 0,
      upstream: 950 - done,
    };
    const { expected, packed, onAtlas } = summarize(
      { sources: [], groups: [{ transform }] } as unknown as County,
      [
        { car: built && { records: built }, published },
      ] as unknown as PublishGroup[],
    );
    return [expected, packed, onAtlas];
  };
  assert.deepEqual(shares(600, 500, 400), [1000, 500, 400]);
  // The files hold older versions of records that are being made again.
  assert.deepEqual(shares(300, 500, 400), [1000, 300, 300]);
  // Published before this node built a file.
  assert.deepEqual(shares(600, null, 400), [1000, 400, 400]);
});
