import assert from "node:assert/strict";
import { test } from "node:test";
import { countyKnobs, edit, sharedKnobs, wrongValue } from "../server/knobs.ts";

const COUNTY = `# Watch the evening load.
state: AZ
dataGroups:
- County
- Tax
pacing: {minGapMs: 500}
sources:
  assessor:
    pacing: {concurrency: 3, dailyCap: 100} # agreed by phone
    batchSize: 50
  recorder:
    browser: {engine: chrome}
publish:
  schedule: {cron: 0 */6 * * *, timeZone: UTC}
`;

test("changes the value in place and leaves every other byte", () => {
  assert.equal(
    edit(COUNTY, [
      { path: ["sources", "assessor", "pacing", "concurrency"], value: 12 },
      { path: ["publish", "schedule", "cron"], value: "*/30 * * * *" },
    ]),
    COUNTY.replace("concurrency: 3", "concurrency: 12").replace(
      "0 */6 * * *",
      '"*/30 * * * *"',
    ),
  );
});

test("adds and removes keys without losing comments or the list style", () => {
  assert.equal(
    edit(COUNTY, [
      { path: ["sources", "recorder", "batchSize"], value: 10 },
      { path: ["sources", "assessor", "pacing", "dailyCap"], value: null },
    ]),
    `# Watch the evening load.
state: AZ
dataGroups:
- County
- Tax
pacing: {minGapMs: 500}
sources:
  assessor:
    pacing: {concurrency: 3} # agreed by phone
    batchSize: 50
  recorder:
    browser: {engine: chrome}
    batchSize: 10
publish:
  schedule: {cron: 0 */6 * * *, timeZone: UTC}
`,
  );
  assert.equal(
    edit("retryMs:\nstate: AZ\n", [{ path: ["retryMs"], value: 5000 }]),
    "retryMs: 5000\nstate: AZ\n",
  );
  assert.equal(
    edit("groups: [a]\npacing: {minGapMs: 5}\n", [
      { path: ["pacing", "minGapMs"], value: null },
      { path: ["retryMs"], value: 5000 },
    ]),
    "groups: [a]\nretryMs: 5000\n",
  );
  assert.equal(
    edit("publishConcurrency: 1\n", [
      { path: ["publishConcurrency"], value: "unlimited" },
    ]),
    "publishConcurrency: false\n",
  );
  assert.equal(
    edit("publish:\n  enabled: true\n", [
      { path: ["publish", "schedule", "cron"], value: "0 0 * * *" },
    ]),
    "publish:\n  enabled: true\n  schedule:\n    timeZone: UTC\n    cron: 0 0 * * *\n",
  );
});

test("shows what a source inherits", () => {
  const knobs = countyKnobs(
    {
      dataGroups: ["Tax"],
      pacing: { minGapMs: 500 },
      sources: {
        a: { pacing: { concurrency: 3 } },
        b: { login: {} } as object,
      },
      publish: {
        schedule: { weekday: "mon", runAt: "02:00", timeZone: "UTC" },
      },
    },
    ["c"],
  );
  const at = (path: string) => {
    const { value, fallback } = knobs.find((k) => k.path.join(".") === path)!;
    return [value, fallback];
  };
  assert.deepEqual(at("sources.a.pacing.concurrency"), [3, 2]);
  assert.deepEqual(at("sources.a.pacing.minGapMs"), [null, 500]);
  assert.deepEqual(at("sources.a.pacing.dailyCap"), [null, null]);
  assert.deepEqual(at("sources.b.pacing.concurrency"), [null, 1]);
  assert.deepEqual(at("sources.c.batchSize"), [null, 300]);
  assert.deepEqual(at("retryMs"), [null, 60000]);
  // A weekly schedule has no cron to change.
  assert.equal(
    knobs.some((k) => k.path[0] === "publish"),
    false,
  );
  assert.deepEqual(sharedKnobs({ publishConcurrency: false })[0], {
    path: ["publishConcurrency"],
    value: "unlimited",
    fallback: 6,
  });
});

test("refuses values the node would refuse", () => {
  const wrong = (key: string, value: number | string | null) =>
    wrongValue({ path: [key], value });
  assert.equal(wrong("concurrency", 4), null);
  assert.equal(wrong("dailyCap", null), null);
  assert.equal(wrong("cron", "0 */6 * * *"), null);
  assert.match(wrong("concurrency", 0)!, /from 1/);
  assert.match(wrong("concurrency", "4")!, /whole number/);
  assert.match(wrong("batchSize", 101)!, /between 1 and 100/);
  assert.match(wrong("minGapMs", 1.5)!, /whole number/);
  assert.match(wrong("cron", null)!, /five cron fields/);
  assert.match(wrong("cron", "@daily")!, /five cron fields/);
});
