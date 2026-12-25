import assert from "node:assert/strict";
import { test } from "node:test";
import type { County, PublishGroup, Source } from "../shared/contract.ts";
import {
  isDone,
  isEndless,
  isMoving,
  leftOut,
  partOf,
  shareOf,
  sourceShare,
  summarize,
  whyEndless,
} from "../src/lib/county.ts";
import { roughly } from "../src/lib/format.ts";

test("a walk through dates counts the days behind it, and all at the end", () => {
  const share = (reached: string, complete: boolean, failed = 0) =>
    sourceShare({
      dates: { from: "2025-01-10", to: "2025-01-01", reached, failed },
      complete,
    } as Source);
  assert.equal(share("2025-01-05", false), 0.5);
  assert.equal(share("2025-01-01", true), 1);
  // Most of its days failed, so it is not almost done.
  assert.equal(share("2025-01-01", false, 8), 0.1);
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
  assert.equal(summarize({ ...county(true, 0), joins }, []).prepareDone, false);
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
    summarize({ sources, joins: [], groups: [] } as unknown as County, [])
      .prepareEtaAt;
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
    const { total, through } = summarize(
      {
        sources: [],
        joins: [],
        groups: [{ name: "Tax", transform }],
      } as unknown as County,
      [
        { group: "Tax", car: built && { records: built }, published },
      ] as unknown as PublishGroup[],
    );
    return [total, ...Object.values(through)];
  };
  assert.deepEqual(shares(600, 500, 400), [1000, 650, 610, 500, 400]);
  // The files hold older versions of records that are being made again.
  assert.deepEqual(shares(300, 500, 400), [1000, 350, 310, 310, 310]);
  // Published before this node built a file.
  assert.deepEqual(shares(600, null, 400), [1000, 650, 610, 400, 400]);
});

test("a data group has only the sources and joins that feed it", () => {
  const county = {
    sources: [{ id: "appraiser" }, { id: "roll" }, { id: "clerk" }],
    joins: [
      { id: "roll_parcels", groups: ["Tax"] },
      { id: "deeds", groups: ["Mortgage"] },
    ],
    groups: [
      { name: "Tax", sources: ["appraiser", "roll"] },
      { name: "Mortgage", sources: ["clerk"] },
    ],
  } as unknown as County;
  const ids = ({ sources, joins }: County) =>
    [...sources, ...joins].map(({ id }) => id);
  assert.deepEqual(
    county.groups.map((g) => ids(partOf(county, g))),
    [
      ["appraiser", "roll", "roll_parcels"],
      ["clerk", "deeds"],
    ],
  );
});

test("what most data groups cannot tell, the county does not either", () => {
  const group = (name: string, done: number, upstream: number | null) => ({
    name,
    transform: {
      done,
      upstream,
      skipped: 0,
      rejected: 0,
      invalid: 0,
      errored: 0,
      waiting: 0,
      retrying: 0,
    },
  });
  const of = (...groups: ReturnType<typeof group>[]) =>
    summarize(
      { sources: [{}], joins: [], groups } as unknown as County,
      [
        { group: "Tax", published: 1000, car: null },
        { group: "Sales History", published: 0, car: null },
      ] as unknown as PublishGroup[],
    );
  const walking = of(group("Tax", 10, 0), group("Mortgage", 5000, null));
  assert.deepEqual([walking.total, walking.more], [null, true]);
  // Half of them have only begun, so few records say nothing.
  assert.equal(of(group("Tax", 9000, 0), group("Deeds", 1, null)).total, null);
  const mostly = of(
    group("Tax", 5000, 4000),
    group("Sales History", 0, 1000),
    group("Mortgage", 10, null),
  );
  assert.deepEqual([mostly.total, mostly.more], [10_010, true]);
  // The old records of one group do not count as the new ones of another.
  const again = of(group("Tax", 100, 900), group("Sales History", 900, 100));
  assert.deepEqual([again.through.publish, again.has.publish], [100, 1000]);
});

test("only old files say so, not what waits for the transform", () => {
  const group = {
    name: "Tax",
    transform: {
      done: 100,
      skipped: 0,
      rejected: 0,
      invalid: 0,
      errored: 0,
      waiting: 500,
      retrying: 0,
      upstream: 400,
    },
  };
  const s = summarize(
    { sources: [{}], joins: [], groups: [group] } as unknown as County,
    [
      { group: "Tax", published: 50, car: { records: 700 } },
    ] as unknown as PublishGroup[],
  );
  assert.deepEqual(
    (["prepare", "transform", "upload", "publish"] as const).map((stage) =>
      shareOf(s, stage),
    ),
    ["60%", "10%", "from before", "5%"],
  );
});

test("a county says which data groups its time left leaves out, and why", () => {
  const county = {
    etaAt: 9,
    endless: ["Tax", "Mortgage"],
    sources: [
      { id: "arcc", complete: false, etaAt: 5 },
      { id: "sandag", complete: false, etaAt: 7 },
      { id: "roll", complete: true, etaAt: null },
    ],
    joins: [
      {
        groups: ["Tax"],
        state: "waiting",
        sources: ["arcc", "sandag", "roll"],
      },
      { groups: ["Deeds"], state: "failed", sources: [] },
    ],
    groups: [],
  } as unknown as County;
  const why = (name: string, of = county) =>
    whyEndless({ name } as County["groups"][number], of);
  assert.equal(isEndless(county), true);
  assert.equal(leftOut(county), "without Tax and 1 more");
  assert.equal(leftOut({ ...county, endless: ["Tax"] }), "without Tax");
  // Nothing is left to say it about.
  assert.equal(leftOut({ ...county, etaAt: null }), null);
  assert.deepEqual(why("Tax"), {
    after: ["arcc", "sandag"],
    at: 7,
    text: null,
  });
  assert.equal(why("Mortgage")!.text, "End unknown");
  // All of its sources are there, only the join has yet to notice.
  const done = county.sources.map((s) => ({ ...s, complete: true }));
  assert.equal(why("Tax", { ...county, sources: done })!.text, "End unknown");
  assert.equal(why("Sales History"), null);
  assert.equal(
    why("Deeds", { ...county, endless: ["Deeds"] })!.text,
    "Joining failed",
  );
});

test("a walk without known totals shows its dates, and never a full bar", () => {
  const group = (name: string, done: number, upstream: number | null) => ({
    name,
    transform: {
      done,
      upstream,
      skipped: 0,
      rejected: 0,
      invalid: 0,
      errored: 0,
      waiting: 0,
      retrying: 0,
    },
  });
  const dates = { from: "2025-01-10", to: "2025-01-01", failed: 0 };
  const of = (...groups: ReturnType<typeof group>[]) =>
    summarize(
      {
        sources: [{ dates: { ...dates, reached: "2025-01-05" } }],
        joins: [],
        groups,
      } as unknown as County,
      [],
    );
  const walking = of(group("Mortgage", 5000, null));
  assert.deepEqual(
    [walking.total, shareOf(walking, "prepare"), shareOf(walking, "transform")],
    [null, "50% of dates", null],
  );
  const mostly = of(
    group("Tax", 9000, 0),
    group("Deeds", 900, 100),
    group("Mortgage", 10, null),
  );
  assert.equal(mostly.dates, null);
  assert.match(shareOf(mostly, "transform")!, /^99% of known$/);
});
