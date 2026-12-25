import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { publishCounty } from "../src/publish-run.ts";
import { test } from "node:test";
import assert from "node:assert/strict";
import { readConfig } from "../src/config.ts";
import { due, parseCron, previousRun } from "../src/publish-schedule.ts";

const county = {
  owner: "studio",
  state: "FL",
  site: "acclaim",
  hosts: ["or.duvalclerk.com"],
  docTypes: ["MTG"],
  packagePath: "/tmp/duval.zip",
  sha256: "a".repeat(64),
  backfill: { startFrom: "2026-01-01", through: "2025-01-01" },
};
const load = (publish?: object, extra: object = {}) =>
  readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root: "/tmp/test" },
      counties: { duval: { ...county, ...extra, publish } },
    }),
  );

test("publishing is off and a dry run unless configured", () => {
  assert.equal(load().counties.duval.publish, undefined);
  assert.deepEqual(load({}).counties.duval.publish, {
    enabled: false,
    onBackfillEnd: false,
    atlasRepo: "elephant-xyz/atlas",
    dryRun: true,
    concurrency: 1,
    allowReplace: false,
    timeoutMs: 300000,
  });
});

test("the publish block is strict and needs a schedule or backfill trigger", () => {
  assert.throws(() => load({ enabled: true, token: "x" }), /token/);
  assert.throws(() => load({ enabled: true }), /publish needs/);
  assert.throws(
    () => load({ enabled: true, onBackfillEnd: true }, { backfill: undefined }),
    /publish needs/,
  );
  assert.throws(
    () =>
      load(
        { enabled: true, onBackfillEnd: true },
        { owner: "another-node", enabled: false },
      ),
    /publish needs/,
  );
  assert.equal(
    load({ enabled: true, onBackfillEnd: true }).counties.duval.publish
      ?.enabled,
    true,
  );
  const weekly = {
    enabled: true,
    schedule: { weekday: "sun", runAt: "03:00", timeZone: "America/New_York" },
  };
  assert.deepEqual(load(weekly).counties.duval.publish?.schedule, {
    weekday: "sun",
    runAt: "03:00",
    timeZone: "America/New_York",
  });
  assert.throws(() =>
    load({ ...weekly, schedule: { ...weekly.schedule, weekday: "sunday" } }),
  );
  assert.throws(() =>
    load({ ...weekly, schedule: { cron: "61 * * * *", timeZone: "UTC" } }),
  );
  assert.throws(() =>
    load({ ...weekly, schedule: { cron: "0 3 * * 0", timeZone: "Mars/Base" } }),
  );
  assert.throws(() => load({ ...weekly, atlasRepo: "not a repo" }));
  assert.throws(() => load({ ...weekly, concurrency: 9 }));
  assert.throws(() => load({ ...weekly, elephantCli: "elephant-cli" }));
});

test("cron fields expand lists, ranges and steps", () => {
  const c = parseCron("*/15 1-3 * * 1,5");
  assert.deepEqual([...c.minute], [0, 15, 30, 45]);
  assert.deepEqual([...c.hour], [1, 2, 3]);
  assert.deepEqual([...c.dow], [1, 5]);
  assert.deepEqual([...parseCron("0 0 * * 7").dow].sort(), [0, 7]);
  assert.throws(() => parseCron("0 0 * *"));
  assert.throws(() => parseCron("0 24 * * *"));
});

test("the latest scheduled time follows the county's time zone and DST", () => {
  const weekly = {
    weekday: "sun",
    runAt: "03:00",
    timeZone: "America/New_York",
  };
  // Sunday 2026-12-13 03:00 EST is 08:00Z.
  assert.equal(
    previousRun(weekly, Date.parse("2026-12-15T12:00:00Z")),
    Date.parse("2026-12-13T08:00:00Z"),
  );
  assert.equal(
    previousRun(weekly, Date.parse("2026-12-13T07:59:00Z")),
    Date.parse("2026-12-06T08:00:00Z"),
  );
  // Sunday 2026-07-12 03:00 EDT is 07:00Z.
  assert.equal(
    previousRun(weekly, Date.parse("2026-07-13T00:00:00Z")),
    Date.parse("2026-07-12T07:00:00Z"),
  );
  // First day of the month, 02:30 UTC.
  assert.equal(
    previousRun(
      { cron: "30 2 1 * *", timeZone: "UTC" },
      Date.parse("2026-12-16T00:00:00Z"),
    ),
    Date.parse("2026-12-01T02:30:00Z"),
  );
});

test("a publish is due after the next scheduled time or once per finished backfill", () => {
  const p = {
    schedule: { cron: "0 3 * * *", timeZone: "UTC" },
    onBackfillEnd: true,
  };
  const now = Date.parse("2026-12-16T04:00:00Z");
  // Never armed: enabling a county never publishes at once.
  assert.equal(due(p, {}, now), null);
  assert.equal(
    due(p, { armedAt: Date.parse("2026-12-16T02:00:00Z") }, now),
    "schedule",
  );
  assert.equal(
    due(
      p,
      {
        armedAt: Date.parse("2026-12-10T00:00:00Z"),
        lastAttempt: Date.parse("2026-12-16T03:05:00Z"),
      },
      now,
    ),
    null,
  );
  assert.equal(due(p, { armedAt: now }, now, "initial"), "backfill");
  // A failed backfill publish is retried a day later, not every minute.
  assert.equal(
    due(p, { armedAt: now, lastAttempt: now - 60000 }, now, "initial"),
    null,
  );
  assert.equal(
    due(p, { armedAt: now, backfillPublished: "initial" }, now, "initial"),
    null,
  );
  assert.equal(
    due({ onBackfillEnd: false }, { armedAt: 0 }, now, "initial"),
    null,
  );
});

test("a county carries its data group as input, Mortgage for older configs", () => {
  assert.equal(load().counties.duval.dataGroup, "Mortgage");
  assert.equal(
    load(undefined, { dataGroup: "Permit" }).counties.duval.dataGroup,
    "Permit",
  );
  for (const bad of ["permit", "Per mit", "", "Permit/x"])
    assert.throws(() => load(undefined, { dataGroup: bad }), /dataGroup/);
});

test("a CLI county needs no legacy handler and publishes hourly by default", () => {
  const transform = {
    packagePath: "/tmp/transform.zip",
    sha256: "b".repeat(64),
  };
  const input = {
    enabled: true,
    packagePath: undefined,
    sha256: undefined,
    docTypes: undefined,
    prepare: {
      workflowZip: "/tmp/workflow.zip",
      sha256: county.sha256,
      batchSize: 5,
      transform,
    },
  };
  const c = load({ enabled: true }, input).counties.duval;
  assert.equal(c.prepare?.batchSize, 5);
  assert.deepEqual(c.publish?.schedule, { cron: "0 * * * *", timeZone: "UTC" });
  assert.equal(c.publish?.dryRun, true);
  assert.throws(() => load(undefined, { ...input, prepare: undefined }));
  assert.throws(
    () =>
      load(
        { enabled: true },
        { ...input, prepare: { ...input.prepare, transform: undefined } },
      ),
    /transform/,
  );
});

test("a manual live publish refuses disabled publishing before looking up the CLI", async (t) => {
  t.mock.method(globalThis, "fetch", async () => {
    throw Error("unexpected network");
  });
  const root = await mkdtemp(join(tmpdir(), "disabled-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const file = join(root, "config.yaml");
  const prepare = {
    workflowZip: county.packagePath,
    sha256: county.sha256,
    transform: { packagePath: county.packagePath, sha256: county.sha256 },
  };
  await writeFile(
    file,
    JSON.stringify(load({ dryRun: false }, { prepare, enabled: true })),
  );
  await assert.rejects(publishCounty(file, "duval"), /publishing is disabled/);
});

test("prepare takes a built-in source or the county's own ZIPs, never both or neither", () => {
  const source = "permits.example.gov";
  const bare = {
    packagePath: undefined,
    sha256: undefined,
    docTypes: undefined,
  };
  const prepare = (p: object) =>
    load({ enabled: true }, { ...bare, prepare: p });
  const c = prepare({ source }).counties.duval;
  assert.equal(c.prepare?.source, source);
  assert.deepEqual(c.publish?.schedule, { cron: "0 * * * *", timeZone: "UTC" });
  const zip = { workflowZip: "/tmp/w.zip", sha256: "a".repeat(64) };
  assert.throws(() => prepare({ source, ...zip }), /not both/);
  assert.throws(() => prepare({}), /needs a source, or workflowZip/);
  assert.throws(() => prepare({ workflowZip: "/tmp/w.zip" }), /needs a source/);
  assert.equal(
    load(undefined, { dataGroup: "Sales History" }).counties.duval.dataGroup,
    "Sales History",
  );
});

test("a county mines a list or dates, not both", () => {
  const prepare = { source: "parcels.example.gov", list: "/tmp/list.csv" };
  const bare = { packagePath: undefined, sha256: undefined };
  const listed = (extra: object) =>
    load({ enabled: true }, { ...bare, enabled: true, prepare, ...extra });
  const c = listed({ backfill: undefined }).counties.duval;
  assert.equal(c.prepare?.list, "/tmp/list.csv");
  assert.throws(() => listed({}), /a list or dates, not both/);
  assert.throws(
    () =>
      load(undefined, {
        enabled: true,
        backfill: undefined,
        recent: undefined,
      }),
    /missing schedule/,
  );
});

test("verification publication needs a distinct safe ID, live uploads and no replacement", () => {
  const settings = {
    enabled: true,
    dryRun: false,
    onBackfillEnd: true,
    verificationId: "check-49",
  };
  assert.equal(
    load(settings).counties.duval.publish?.verificationId,
    settings.verificationId,
  );
  for (const bad of ["", "../production", "a/b", "A B", null, 123])
    assert.throws(() => load({ ...settings, verificationId: bad }));
  assert.throws(() => load({ ...settings, dryRun: true }));
  assert.throws(() => load({ ...settings, allowReplace: true }));
});

test("replaceGroups and pausedGroups name data groups of the county", () => {
  const shared = (publish: object) =>
    readConfig(
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root: "/tmp/test" },
        counties: {
          volusia: {
            state: "FL",
            owner: "studio",
            generation: 1,
            hosts: ["vcpa.vcgov.org"],
            dataGroups: ["County", "Property Improvement"],
            publish,
          },
        },
      }),
    );
  const pausedGroups = ["Property Improvement"];
  assert.deepEqual(
    shared({ pausedGroups }).counties.volusia.publish?.pausedGroups,
    pausedGroups,
  );
  assert.throws(() => shared({ pausedGroups: ["Tax"] }), /not in dataGroups/);
  const replaceGroups = { "Property Improvement": "baguold" };
  assert.deepEqual(
    shared({ replaceGroups }).counties.volusia.publish?.replaceGroups,
    replaceGroups,
  );
  assert.throws(
    () => shared({ replaceGroups: { Tax: "baguold" } }),
    /not in dataGroups/,
  );
  assert.throws(() => shared({ replaceGroups: { County: "" } }));
  assert.throws(() => load({ replaceGroups }), /not in dataGroups/);
  assert.throws(
    () =>
      shared({
        enabled: true,
        dryRun: false,
        verificationId: "check-1",
        replaceGroups,
      }),
    /verification needs/,
  );
});
