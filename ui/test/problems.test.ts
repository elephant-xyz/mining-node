import { Effect } from "effect";
import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";
import {
  NO_CAUSE,
  type County,
  type FailureKind,
  type PublishGroup,
  type Reason,
  type Source,
} from "../shared/contract.ts";
import { failuresOf, readFacts } from "../server/collect/problems/facts.ts";
import {
  problemsOf,
  snapshot,
  surgesBetween,
  type Known,
} from "../server/collect/problems/items.ts";
import {
  findFailing,
  readSamples,
} from "../server/collect/problems/samples.ts";
import { cause, readLogLine } from "../server/collect/problems/texts.ts";
import { Live } from "../server/live.ts";
import { matches, problemRows } from "../src/lib/problems.ts";
import { causes } from "../src/lib/reasons.ts";

const finish = <A>(work: Generator<void, A>): A => {
  for (;;) {
    const step = work.next();
    if (step.done) return step.value;
  }
};

/** A county database made by the node's own migrations. */
function county() {
  const db = new DatabaseSync(":memory:");
  const folder = new URL("../../migrations/", import.meta.url);
  for (const name of readdirSync(folder).toSorted())
    db.exec(readFileSync(new URL(`${name}/migration.sql`, folder), "utf8"));
  let id = 0;
  return {
    db,
    step(o: Record<string, string | number | null>) {
      const step = {
        archive_id: `s-${++id}`,
        config_commit: "new",
        consumer_id: "transform:parcels:property",
        kind: "transform",
        dataset_id: "parcels",
        transform_id: "property",
        publication_group: "County",
        status: "completed",
        attempts: 1,
        updated_at: id,
        ...o,
      };
      db.prepare(
        `INSERT INTO steps (${Object.keys(step).join()}) VALUES (${Object.keys(step).map(() => "?")})`,
      ).run(...Object.values(step));
      db.prepare(
        `INSERT INTO records (archive_id, kind, config_commit, source_id, run_id, record_key, row, location, sha256, bytes, registered_at)
         VALUES (?, 'source', 'new', 'assessor', 'list-1', ?, ?, '', '', 0, 0)`,
      ).run(step.archive_id, `r-${id}`, `{"parcel_id":"P${id}"}`);
    },
    request(o: { run: string; attempts: number; error: string | null }) {
      db.prepare(
        `INSERT INTO requests (source_id, config_commit, run_id, record_index, record_key, row, attempts, next_retry_at, last_error)
         VALUES ('clerk', 'new', ?, ?, '', '{}', ?, ?, ?)`,
      ).run(o.run, ++id, o.attempts, o.attempts ? 9 : null, o.error);
    },
  };
}

test("counts why records did not come out, for the current version only", () => {
  const { db, step } = county();
  for (let i = 0; i < 4100; i++)
    step({
      status: "rejected",
      reason: i % 41 ? "INVALID_SITUS" : "NO_NUMBER",
    });
  step({ status: "rejected", reason: "VALIDATION_FAILED" });
  step({ status: "rejected", reason: "RETRY_EXHAUSTED" });
  step({ status: "skipped", reason: "NO_SALE" });
  step({ status: "rejected", reason: "OLD", config_commit: "old" });
  step({ consumer_id: "assemble:parcels", kind: "assemble" });
  step({});
  const { reasons, steps } = finish(readFacts(db, "new"));
  assert.deepEqual(
    reasons.map((r) => [r.group, r.transform, r.kind, r.code, r.count]),
    [
      ["County", "property", "rejected", "INVALID_SITUS", 4000],
      ["County", "property", "rejected", "NO_NUMBER", 100],
      ["County", "property", "errored", "RETRY_EXHAUSTED", 1],
      ["County", "property", "invalid", "VALIDATION_FAILED", 1],
      ["County", "property", "skipped", "NO_SALE", 1],
    ],
  );
  assert.deepEqual(steps, []);

  // Codes with record numbers in them do not hide the two that mean something.
  const many = county();
  for (let i = 0; i < 300; i++)
    many.step({ status: "rejected", reason: `BAD_${i}` });
  many.step({ status: "rejected", reason: "VALIDATION_FAILED" });
  const capped = finish(readFacts(many.db, "new")).reasons;
  assert.equal(capped.length, 202);
  assert.deepEqual([capped[0]!.code, capped[0]!.count], ["Other reasons", 100]);
  assert.equal(capped.at(-1)!.kind, "invalid");
});

test("shows the newest records behind a reason by the name people use", () => {
  const { db, step } = county();
  for (let i = 1; i <= 60; i++)
    step({ status: "rejected", reason: "BAD", updated_at: 1000 - i });
  step({ status: "rejected", reason: "OTHER", updated_at: 5000 });
  const found = finish(
    readSamples(db, "new", {
      group: "County",
      transform: "property",
      kind: "rejected",
      code: "BAD",
    }),
  );
  assert.equal(found.length, 50);
  assert.deepEqual(found[0], {
    record: "P1",
    source: "assessor",
    at: 999,
    error: null,
    full: null,
    attempts: null,
    retryAt: null,
  });
});

test("finds the cause in a report, also in one that was cut off", () => {
  // What the node stores since it puts the cause first.
  assert.equal(
    cause(
      String.raw`{"error_kind":"workflow_failed","error":"Error: Form \"A\" is gone\n    at list (handler.js:62:47)","command":"pre`,
    ),
    'Error: Form "A" is gone',
  );
  assert.equal(cause('{"error_kind":"rate_limited"}'), "rate_limited");
  // What older nodes stored: only the path of the input.
  assert.equal(
    cause('{"command":"prepare","operation":"fetch","input":"data/x'),
    null,
  );
  assert.equal(
    cause("validate failed: valid=false error_count=3"),
    "validate failed: valid=false error_count=3",
  );
  assert.deepEqual(
    readLogLine(
      '[local-cli] lake.clerk: list 2025-08-24 failed: {"error_kind":"rate_limited"}',
    ),
    { kind: "list", source: "lake.clerk", error: "rate_limited" },
  );
});

test("reads failing downloads per source and what most of them say", () => {
  const { db, request } = county();
  db.exec(`INSERT INTO sources VALUES ('clerk', 'new',
    '{"retries":[{"run":"2025-01-02"},{"run":"2025-01-03"}]}')`);
  request({ run: "2025-01-01", attempts: 0, error: null });
  request({ run: "2025-01-02", attempts: 7, error: "HTTP 500 for 1" });
  request({ run: "2025-01-03", attempts: 6, error: "HTTP 500 for 2" });
  request({ run: "2025-01-03", attempts: 1, error: "Timeout" });
  // The date that is walked now: the node does not call it failed yet.
  request({ run: "2025-01-04", attempts: 1, error: "Timeout" });
  request({ run: "catch-up", attempts: 9, error: "Timeout" });
  assert.deepEqual(finish(readFacts(db, "new")).downloads, [
    {
      source: "clerk",
      runs: 2,
      errors: [
        { text: "HTTP 500 for 1", count: 2 },
        { text: "Timeout", count: 2 },
      ],
      gaveUp: [],
    },
  ]);
  // The node leaves dates alone that a walk no longer goes back to.
  request({ run: "2024-12-31-backfill-1", attempts: 9, error: "Timeout" });
  const [clerk] = finish(readFacts(db, "new", () => "2025-01-01")).downloads;
  assert.equal(clerk!.runs, 2);
});

test("tells records that were given up apart from those that are tried again", () => {
  const { db, request } = county();
  db.exec("INSERT INTO sources VALUES ('clerk', 'new', '{}')");
  request({ run: "2025-01-02", attempts: 13, error: "Restricted parcel" });
  db.exec("UPDATE requests SET gave_up_at = 5");
  request({ run: "2025-01-02", attempts: 2, error: "Restricted parcel" });
  const facts = finish(readFacts(db, "new"));
  const reasons = failuresOf(facts);
  assert.deepEqual(
    reasons.map((r) => [r.kind, r.code, r.count]),
    [
      ["download", "Restricted parcel", 1],
      ["unavailable", "Restricted parcel", 1],
    ],
  );
  const tries = reasons.map((r) =>
    finish(readSamples(db, "new", { county: "lake", ...r })).map(
      (found) => found.attempts,
    ),
  );
  assert.deepEqual(tries, [[2], [13]]);
  const rows = problemRows(
    { items: [], reasons: reasons.map((r) => ({ county: "lake", ...r })) },
    [],
  );
  assert.deepEqual(
    rows.map((r) => [r.state, r.title]),
    [
      ["slowed", "lake clerk cannot download 1 record"],
      ["rejected", "lake clerk gave up on 1 record"],
    ],
  );
  // The dashboard may be newer than the node.
  db.exec("DROP INDEX requests_given_up");
  db.exec("ALTER TABLE requests DROP COLUMN gave_up_at");
  assert.deepEqual(
    failuresOf(finish(readFacts(db, "new"))).map((r) => [r.kind, r.count]),
    [["download", 2]],
  );
});

test("tells every kind of failure with the records behind it", () => {
  const { db, request, step } = county();
  const day = (date: string, attempt: number) => ({
    date,
    run: date,
    due: 77,
    attempt,
  });
  db.prepare("INSERT INTO sources VALUES ('clerk', 'new', ?)").run(
    JSON.stringify({ retries: [day("2025-01-02", 1), day("2025-01-05", 3)] }),
  );
  const cut = '{"command":"prepare","input":"data/x';
  const full = String.raw`{"error":"Error: Parcel 12 is gone\n    at fetch (a.js:1)"}`;
  request({ run: "2025-01-02", attempts: 2, error: full });
  request({ run: "2025-01-02", attempts: 1, error: cut });
  // More than one page, all at the same moment.
  for (let i = 0; i < 4500; i++)
    request({ run: "2025-01-03", attempts: 1, error: `HTTP 500 for ${i}` });
  step({ status: "failed", next_retry_at: 5, last_error: "Killed" });
  step({ status: "blocked", last_error: "Bad ZIP" });
  step({ status: "rejected", reason: "BAD" });
  db.exec(`INSERT INTO datasets (dataset_id, config_commit, sources, transforms, completed_sources, status, last_error, job)
    VALUES ('deeds', 'new', '[]', '[]', '{}', 'failed', 'Invalid row 146', '{"blockedUntil":88}')`);

  const failures = failuresOf(finish(readFacts(db, "new")));
  assert.deepEqual(
    failures.map((r) => [r.kind, r.group, r.code, r.count]),
    [
      ["download", "clerk", "HTTP 500 for 0", 4500],
      ["download", "clerk", "Error: Parcel 12 is gone", 1],
      ["download", "clerk", "CAUSE_NOT_KEPT", 1],
      ["join", "deeds", "Invalid row 146", 1],
      ["retrying", "County", "Killed", 1],
      ["blocked", "County", "Bad ZIP", 1],
    ],
  );
  const behind = failures.map((r) => finish(readSamples(db, "new", r)));
  assert.deepEqual(
    behind.map((s) => s.length),
    [50, 1, 1, 1, 1, 1],
  );
  assert.deepEqual(behind[1]![0]!.full, full);
  assert.equal(behind[2]![0]!.error, null);
  assert.deepEqual(
    behind.slice(3).map(([s]) => [s!.record, s!.error, s!.retryAt]),
    [
      ["deeds", "Invalid row 146", 88],
      ["P4503", "Killed", 5],
      ["P4504", "Bad ZIP", null],
    ],
  );
  // A date whose downloads failed was listed.
  const dates = finish(
    readSamples(db, "new", {
      group: "clerk",
      transform: "",
      kind: "list",
      code: "rate_limited",
    }),
  );
  assert.deepEqual(
    dates.map((d) => [d.record, d.error, d.attempts, d.retryAt]),
    [["2025-01-05", "rate_limited", 3, 77]],
  );

  const look = (text: string) =>
    finish(findFailing(db, "new", ["clerk"], text)).map((f) => [
      f.kind,
      f.group,
      f.record,
    ]);
  assert.deepEqual(look("p4505"), [["rejected", "County", "P4505"]]);
  assert.deepEqual(look("p4503"), [["retrying", "County", "P4503"]]);
  assert.deepEqual(look("nobody"), []);
});

test("looks through every waiting record, also those due at one moment", () => {
  const { db, step } = county();
  const all = ["failed", "blocked"].flatMap((status) =>
    [null, 7].map((next_retry_at) => ({ status, next_retry_at })),
  );
  for (const o of all) for (let i = 0; i < 700; i++) step(o);
  // The last one of each kind.
  for (const [i, { status }] of all.entries()) {
    const text = `P${700 * (i + 1)}`;
    const found = finish(findFailing(db, "new", [], text));
    assert.deepEqual(
      found.map((f) => [f.record, f.kind]),
      [[text, status === "blocked" ? "blocked" : "retrying"]],
    );
  }
});

test("what an error must not tell is hidden, and its records are found all the same", async () => {
  const { db, request, step } = county();
  db.exec(`INSERT INTO sources VALUES ('clerk', 'new', '{}')`);
  const secret = "GET https://a.b/?token=SECRET123 failed at /home/bob/x";
  request({ run: "2025-01-02", attempts: 2, error: secret });
  step({ status: "rejected", reason: secret });
  // Another secret makes no other error.
  request({
    run: "2025-01-02",
    attempts: 2,
    error: secret.replace("123", "456"),
  });
  step({ status: "rejected", reason: secret.replace("123", "456") });
  // Too long, and cut in the middle of a password.
  const long = `${"x".repeat(470)} https://bob:${"SECRET123".repeat(9)}@a.b`;
  step({ status: "failed", last_error: long });
  const facts = finish(readFacts(db, "new"));
  const reasons = [...facts.reasons, ...failuresOf(facts)].map((r) => ({
    county: "lake",
    ...r,
  }));
  const sent = await Effect.gen(function* () {
    const live = yield* Live;
    yield* live.set("problems", { at: 1, items: [], reasons, missing: [] });
    return live.snapshot(true).state.problems!.reasons;
  }).pipe(Effect.provide(Live.layer), Effect.runPromise);
  assert.deepEqual(
    sent.map((r) => [r.kind, r.count]),
    [
      ["rejected", 2],
      ["download", 2],
      ["retrying", 1],
    ],
  );
  assert.doesNotMatch(JSON.stringify(sent), /SECRET|bob/);
  for (const reason of sent) {
    const found = finish(readSamples(db, "new", reason));
    assert.equal(found.length, reason.count, reason.kind);
    assert.doesNotMatch(JSON.stringify(found), /SECRET|bob/);
  }
  const found = finish(findFailing(db, "new", [], "parcel"));
  assert.doesNotMatch(JSON.stringify(found), /SECRET123|bob/);
});

test("one error with other numbers is one row, two codes of a script are two", () => {
  const rows = (kind: Reason["kind"], ...codes: string[]) =>
    causes(
      codes.map((code, i) => ({
        county: `c${i}`,
        group: "g",
        transform: "",
        kind,
        code,
        count: 1,
      })),
    ).map((c) => c.count);
  assert.deepEqual(rows("download", "HTTP 500 for 12", "HTTP 500 for 87"), [2]);
  assert.deepEqual(rows("rejected", "BAD_1", "BAD_2"), [1, 1]);
  assert.deepEqual(rows("download", "HTTP 404", "HTTP 500"), [1, 1]);
});

const source = (o: Partial<Source>): Source => ({
  id: "clerk",
  host: null,
  kind: "dates",
  total: null,
  done: 0,
  retrying: 0,
  unavailable: 0,
  active: 0,
  perMinute: null,
  etaAt: null,
  complete: false,
  dates: null,
  pausedUntil: null,
  error: null,
  pace: { concurrency: 1, gapMs: null, dailyCap: null, today: null },
  ...o,
});
const group = (o: Partial<PublishGroup>): PublishGroup => ({
  id: "lake/mortgage",
  county: "lake",
  countyTitle: "Lake, FL",
  group: "Mortgage",
  phase: "failed",
  dryRun: false,
  detail: null,
  since: null,
  progress: null,
  position: null,
  newRecords: 0,
  published: 0,
  nextAt: null,
  error: null,
  retryAt: null,
  attempt: 0,
  pr: null,
  last: null,
  car: null,
  ...o,
});
const lake = (sources: Source[]): County => ({
  name: "lake",
  title: "Lake, FL",
  running: true,
  health: "ok",
  note: null,
  etaAt: null,
  endless: [],
  sources,
  joins: [],
  groups: [],
});
const known = (o: Partial<Known>): Known => ({
  live: {},
  titles: new Map([
    ["lake", "Lake, FL"],
    ["polk", "Polk, FL"],
  ]),
  verdicts: {},
  facts: new Map(),
  outdated: new Map(),
  surges: [],
  ...o,
});

test("joins equal causes and leaves ordinary retries out", () => {
  const space = (need: number) =>
    `Insufficient disk space for publication: need ${need} bytes including reserve, 9 available`;
  const items = problemsOf(
    known({
      verdicts: { lake: "assigned", polk: "plan error: no list for clerk" },
      live: {
        publishing: {
          at: 0,
          slots: 1,
          builtAt: null,
          recent: [],
          groups: [
            group({ error: space(100), attempt: 21, since: 7, retryAt: 50 }),
            group({
              id: "polk/mortgage",
              county: "polk",
              countyTitle: "Polk, FL",
              error: space(222),
              attempt: 22,
              since: 5,
              retryAt: 60,
            }),
            group({ id: "lake/tax", error: "HTTP 502", attempt: 1 }),
            group({
              id: "lake/county",
              group: "County",
              phase: "blocked",
              error: "set publish.allowReplace after deciding",
            }),
          ],
        },
        pipeline: {
          at: 0,
          slow: [],
          unread: 0,
          totals: {} as never,
          counties: [
            lake([
              source({
                error: "Waiting to retry failed preparation",
                dates: { from: "", to: "", reached: "", failed: 20_345 },
                pace: { concurrency: 1, gapMs: 0, dailyCap: 1, today: 1 },
              }),
              source({ id: "gis", error: "gis list failed: no such file" }),
            ]),
          ],
        },
      },
      facts: new Map([
        [
          "lake",
          {
            reasons: [],
            steps: [],
            joins: [],
            downloads: [{ source: "clerk", runs: 7, errors: [], gaveUp: [] }],
          },
        ],
      ]),
    }),
  );
  assert.deepEqual(
    items.map((i) => [i.severity, i.title]),
    [
      ["stop", "Polk: The county's plan cannot be made"],
      [
        "stop",
        "Atlas already has records this node did not publish: Lake County",
      ],
      ["stop", "Lake gis cannot download"],
      [
        "slow",
        "Not enough disk space to build Lake Mortgage and Polk Mortgage",
      ],
    ],
  );
  const { detail, since, retryAt, counties } = items[3]!;
  assert.deepEqual(
    [detail, since, retryAt, counties],
    [`${space(100)}\n${space(222)}`, 5, 50, ["lake", "polk"]],
  );
  // A county's own page tells only of that county.
  assert.deepEqual(
    items[3]!.each.map((e) => [e.counties, e.title, e.detail, e.since]),
    [
      [["lake"], "Not enough disk space to build Lake Mortgage", space(100), 7],
      [["polk"], "Not enough disk space to build Polk Mortgage", space(222), 5],
    ],
  );
});

test("tells every problem once, in the words of what happens next", () => {
  const reason = (kind: FailureKind, o: Partial<Reason> = {}): Reason => ({
    kind,
    county: "lake",
    group: "clerk",
    transform: "",
    code: "HTTP 500",
    count: 2,
    ...o,
  });
  const counties = [
    lake([
      source({ pace: { concurrency: 1, gapMs: 0, dailyCap: 1, today: 1 } }),
    ]),
    { ...lake([]), name: "polk", title: "Polk, FL" },
  ];
  const full =
    "Insufficient disk space for publication: need 5 bytes including reserve, 9 available";
  const mortgage = { group: "Mortgage", code: full, count: 1 };
  const items = problemsOf(
    known({
      live: {
        publishing: {
          at: 0,
          slots: 1,
          builtAt: null,
          recent: [],
          groups: [
            group({ error: full, attempt: 21, retryAt: 50 }),
            group({
              id: "polk/mortgage",
              county: "polk",
              countyTitle: "Polk, FL",
              error: full,
              attempt: 22,
              retryAt: 60,
            }),
          ],
        },
        pipeline: {
          at: 0,
          slow: [],
          unread: 0,
          totals: {} as never,
          counties: [lake([source({ id: "gis", error: "no such file" })])],
        },
      },
    }),
  );
  const reasons = [
    reason("publish", mortgage),
    reason("publish", { ...mortgage, county: "polk" }),
    reason("download", { group: "gis", count: 4 }),
    reason("list", { code: NO_CAUSE, count: 20_337 }),
    reason("download", { code: NO_CAUSE, count: 9 }),
    reason("download"),
    reason("rejected", { group: "Permits", code: "NO_ADDRESS" }),
    reason("rejected", { county: "polk", group: "Tax", code: "NO_ADDRESS" }),
    reason("rejected", { group: "Permits", code: "Error: bad", count: 1 }),
  ];
  const tell = (only?: string) =>
    problemRows({ items, reasons }, counties, only).map((r) => [
      r.state,
      r.title,
      r.why,
      r.reasons.length,
    ]);
  const cap = "Its settings allow only 1 request a day (dailyCap).";
  assert.deepEqual(tell(), [
    ["stopped", "Lake gis cannot download", "no such file", 1],
    [
      "slowed",
      "Not enough disk space to build Lake Mortgage and Polk Mortgage",
      problemRows({ items, reasons }, counties)[1]!.why,
      2,
    ],
    ["slowed", "Lake clerk cannot list 20,337 dates", cap, 1],
    ["slowed", "Lake clerk cannot download 11 records", "HTTP 500", 2],
    ["rejected", "No address", "2 data groups in 2 counties", 2],
    ["rejected", "bad", "Lake Permits", 1],
  ]);
  assert.deepEqual(
    tell("polk").map(([state, title, , n]) => [state, title, n]),
    [
      ["slowed", "Not enough disk space to build Polk Mortgage", 1],
      ["rejected", "No address", 1],
    ],
  );
  // Of a part only its own records are counted.
  const tax = reason("rejected", { group: "Tax", code: "NO_ADDRESS" });
  const [one] = problemRows(
    { items, reasons: [...reasons, tax] },
    counties,
    "lake",
    "Tax",
  );
  assert.deepEqual(one!.reasons, [tax]);
  // The line says "2 data groups in 2 counties", a search still finds them.
  const titles = new Map([["polk", "Polk, FL"]]);
  for (const text of ["polk, fl", "permits", "NO_ADDRESS", "no address"])
    assert.ok(
      problemRows({ items, reasons }, counties).some(
        (r) => r.count === 4 && matches(r, text, titles),
      ),
      text,
    );
  // No reason is lost, and none is told twice.
  assert.deepEqual(
    problemRows({ items, reasons }, counties)
      .flatMap((r) => r.reasons)
      .toSorted((a, b) => reasons.indexOf(a) - reasons.indexOf(b)),
    reasons,
  );
});

test("says that work is slow, but not just after a start", () => {
  const now = 100 * 60_000;
  const seen = (startedAt: number | null, draining = false) =>
    problemsOf(
      known({
        verdicts: {
          lake: "running",
          polk: "switching to the new configuration",
        },
        live: {
          node: {
            id: "n",
            version: null,
            up: true,
            restateUp: true,
            startedAt,
            update: null,
            draining,
            diskLevel: null,
            dashboard: "",
            readOnly: true,
          },
          pipeline: {
            at: now,
            totals: {} as never,
            counties: [],
            slow: [{ stage: "transform", perMinute: 70, usual: 1213 }],
            unread: 0,
          },
        },
      }),
    ).map((p) => [p.id, p.title, p.hint]);
  const notice = [
    [
      "pace:transform",
      "Transform is slow: 70 records a minute where records wait, usually about 1,200",
      "One county is switching to a new configuration and waits meanwhile.",
    ],
  ];
  assert.deepEqual(seen(null), notice);
  assert.deepEqual(seen(now - 31 * 60_000), notice);
  assert.deepEqual(seen(now - 29 * 60_000), []);
  assert.deepEqual(seen(null, true), []);
});

test("tells of a join that waits for a failing download", () => {
  const stuck = "County and Tax wait for one download that keeps failing";
  const error = "clerk cannot download 12-3: HTTP 404";
  const join = {
    id: "parcels",
    sources: ["clerk"],
    groups: [],
    done: 0,
    total: 9,
  };
  const [item, ...more] = problemsOf(
    known({
      live: {
        pipeline: {
          at: 0,
          slow: [],
          unread: 0,
          totals: {} as never,
          counties: [
            {
              ...lake([source({ kind: "list" })]),
              joins: [
                { ...join, state: "waiting", stuck, error },
                { ...join, state: "waiting", stuck: null, error: null },
              ],
            },
          ],
        },
      },
    }),
  );
  assert.deepEqual(
    [item!.severity, item!.title, item!.detail, more],
    ["slow", `Lake ${stuck}`, error, []],
  );
});

test("a node that is down is the first problem", () => {
  const items = problemsOf(
    known({
      live: {
        node: {
          id: "n",
          version: null,
          up: false,
          restateUp: true,
          startedAt: null,
          update: null,
          draining: false,
          diskLevel: "critical",
          dashboard: "",
          readOnly: true,
        },
      },
    }),
  );
  assert.deepEqual(
    items.map((i) => i.id),
    ["node", "disk"],
  );
});

test("notices rejections far above the county's own, but not redone ones", () => {
  const at = (done: number, rejected: number, time: number) =>
    snapshot(
      {
        at: time,
        slow: [],
        unread: 0,
        totals: {} as never,
        counties: [
          {
            ...lake([]),
            groups: [
              {
                name: "County",
                key: "county",
                sources: [],
                transform: {
                  done,
                  rejected,
                  skipped: 0,
                  invalid: 0,
                  errored: 0,
                  waiting: 0,
                  retrying: 0,
                  active: 0,
                  upstream: null,
                  perMinute: null,
                  etaAt: null,
                },
              },
            ],
          },
        ],
      },
      [
        {
          county: "lake",
          group: "County",
          transform: "property",
          kind: "rejected",
          code: "INVALID_SITUS",
          count: rejected,
        },
      ],
    );
  const then = at(9000, 1000, 1);
  assert.deepEqual(surgesBetween(then, at(9200, 1800, 2)), [
    {
      county: "lake",
      group: "County",
      now: 0.8,
      before: 0.1,
      code: "INVALID_SITUS",
      since: 1,
      count: 800,
    },
  ]);
  assert.deepEqual(surgesBetween(then, at(9900, 1100, 2)), []);
  assert.deepEqual(surgesBetween(then, at(9200, 300, 2)), []);
});
