import assert from "node:assert/strict";
import { once } from "node:events";
import { existsSync } from "node:fs";
import {
  appendFile,
  cp,
  mkdir,
  mkdtemp,
  readFile,
  rm,
  writeFile,
} from "node:fs/promises";
import { createServer } from "node:http";
import {
  createServer as createHttp2Server,
  type ServerHttp2Session,
} from "node:http2";
import { tmpdir } from "node:os";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { setTimeout as wait } from "node:timers/promises";
import { test, type TestContext } from "node:test";
import * as r from "@restatedev/restate-sdk";
import { countyMigrated, openCountyDb } from "../src/county-db.ts";
import { readConfig } from "../src/config.ts";
import {
  migrateCounty,
  type MigrationStatus,
} from "../src/county-migration.ts";
import type { CountyPlan } from "../src/county-plan.ts";
import { DECIMAL_GB } from "../src/disk-pressure.ts";
import { sourceArchiveKey, sourceRecordKey } from "../src/input-state.ts";
import { start } from "../src/main.ts";
import { elephantCli, type Cli } from "../src/mortgage-publish.ts";
import { services, type ServiceOptions } from "../src/services.ts";
import type { SharedPublisherStatus } from "../src/shared-publisher.ts";
import { runningVersion } from "../src/updates.ts";
import {
  appliedSettings,
  changeCounties,
  cliFlag,
  createRuntimeHarness,
  fakeAtlas,
  fakePublishCli,
  hillsboroughConfig,
  openGate,
  pacing,
  pinalConfig,
  reprocessReq,
  type ServiceDef,
  startRestate,
  toCliPlanReport,
} from "./shared-input-harness.ts";

// Written by the real handlers of the release before county databases, on a
// real Restate server with a fake elephant-cli. Pinal: one parcel in each
// state, stopped during a fetch. Hillsborough: a finished joined dataset.
// oxlint-disable-next-line typescript/no-explicit-any -- stored JSON of many shapes
type Json = any;
type Fixture = {
  state: {
    service_name: string;
    service_key: string;
    key: string;
    value_utf8: string;
  }[];
  files: Record<string, string>;
};
const fixture: Fixture = JSON.parse(
  await readFile(
    new URL("fixtures/old-county-progress.json", import.meta.url),
    "utf8",
  ),
);

const A = "a".repeat(40);
const B = "b".repeat(40);
const pinal = {
  state: "AZ",
  county: "pinal",
  scriptCounty: "pinal",
  fips: "04021",
};
const hillsborough = {
  state: "FL",
  county: "hillsborough",
  scriptCounty: "hillsborough",
  fips: "12057",
};
const polk = {
  state: "FL",
  county: "polk",
  scriptCounty: "polk",
  fips: "12105",
};
const PINAL_SOURCE = `prepare-sources/pinal/assessor/${A}/`;

/** Restate's admin API over SQLite, which runs the same queries. */
async function fakeAdmin(t: TestContext) {
  const db = new DatabaseSync(":memory:");
  db.exec(`CREATE TABLE state (service_name, service_key, key, value_utf8);
    CREATE INDEX state_key ON state (service_name, service_key);
    CREATE TABLE sys_invocation (id, target_service_name, target_service_key,
      target_handler_name, status, last_failure_error_code)`);
  let before: (sql: string) => void = () => {};
  let beforeKill: (id: string) => void = () => {};
  let end = "]}";
  const server = createServer(async (req, res) => {
    // The copy blocks for longer than a server keeps an idle connection.
    if (req.headers.connection !== "close") return res.writeHead(500).end();
    if (req.method === "PATCH") {
      const [, , id, action] = req.url!.split("/");
      // A cancelled call would first replay its old journal on the new code.
      if (action !== "kill") return res.writeHead(405).end();
      beforeKill(id);
      const call = db
        .prepare("SELECT status FROM sys_invocation WHERE id = ?")
        .get(id);
      db.prepare(
        "UPDATE sys_invocation SET status = 'completed' WHERE id = ?",
      ).run(id);
      const ended = call?.status === "completed" ? 409 : 200;
      return res.writeHead(call ? ended : 404).end();
    }
    let body = "";
    for await (const chunk of req) body += chunk;
    before(JSON.parse(body).query);
    let rows;
    try {
      rows = db.prepare(JSON.parse(body).query).iterate();
    } catch {
      return res.writeHead(500).end();
    }
    res.write('{"rows":[');
    let comma = "";
    for (const row of rows) {
      res.write(comma + JSON.stringify(row));
      comma = ",";
    }
    res.end(end);
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => server.close());
  const { port } = server.address() as { port: number };
  return {
    url: "http://127.0.0.1:" + port,
    db,
    beforeQuery(hook: typeof before) {
      before = hook;
    },
    beforeKill(hook: typeof beforeKill) {
      beforeKill = hook;
    },
    cutAnswers: () => void (end = ""),
  };
}

async function writeOldFiles(root: string) {
  for (const [name, text] of Object.entries(fixture.files)) {
    await mkdir(dirname(join(root, name)), { recursive: true });
    await writeFile(join(root, name), text.replaceAll("<root>", root));
  }
}

/** A node as the previous release left it. */
async function oldNode(t: TestContext) {
  const root = await mkdtemp(join(tmpdir(), "county-migration-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  await writeOldFiles(root);
  const admin = await fakeAdmin(t);
  const add = admin.db.prepare("INSERT INTO state VALUES (?, ?, ?, ?)");
  for (const r of fixture.state)
    add.run(r.service_name, r.service_key, r.key, r.value_utf8);
  return {
    root,
    url: admin.url,
    admin: admin.db,
    beforeQuery: admin.beforeQuery,
    beforeKill: admin.beforeKill,
    cutAnswers: admin.cutAnswers,
    migrate: (county = pinal, name?: string) =>
      migrateCounty({
        name,
        admin: admin.url,
        root,
        storage: { provider: "filesystem", root },
        county,
      }),
    open(fips = pinal.fips) {
      const db = openCountyDb(root, fips);
      t.after(() => db.$client.close());
      const all = (sql: string) =>
        db.$client
          .prepare(sql)
          .all()
          .map((row) => Object.values(row));
      return { all };
    },
    /** Changes the stored values whose place matches; null removes them. */
    edit(
      service: string,
      name: string,
      change: (value: Json) => unknown,
      which: (value: Json) => boolean = () => true,
    ) {
      const rows = admin.db
        .prepare(
          "SELECT rowid, value_utf8 FROM state WHERE service_name = ? AND key LIKE ? ORDER BY service_key, key",
        )
        .all(service, name) as { rowid: number; value_utf8: string }[];
      const row = rows.find((r) => which(JSON.parse(r.value_utf8)));
      assert.ok(row, "nothing to change");
      const value = JSON.parse(row.value_utf8);
      const next = change(value);
      if (next === null)
        admin.db.prepare("DELETE FROM state WHERE rowid = ?").run(row.rowid);
      else
        admin.db
          .prepare("UPDATE state SET value_utf8 = ? WHERE rowid = ?")
          .run(JSON.stringify(next ?? value), row.rowid);
    },
  };
}

test("a county's old progress moves into its database and matches exactly", async (t) => {
  const node = await oldNode(t);
  const result = await node.migrate();
  assert.deepEqual(result.samples ?? [], []);
  assert.equal(result.state, "migrated");
  assert.deepEqual(result.counts, {
    county: 1,
    sources: 1,
    requests: 3,
    records: 6,
    steps: 18,
    datasets: 0,
    publications: 13,
  });

  const { all } = node.open();
  assert.deepEqual(
    all(`SELECT json_extract(row, '$.parcel_id'), cleanup_phase,
      group_concat(transform_id || '=' || status || '/' || attempts, ' ' ORDER BY transform_id)
      FROM records JOIN steps USING (archive_id) GROUP BY archive_id ORDER BY record_index`),
    [
      [
        "P1",
        "deleted",
        "county=completed/1 sales_history=completed/1 tax=completed/1",
      ],
      [
        "P2 tax-fails",
        null,
        "county=completed/1 sales_history=completed/1 tax=failed/1",
      ],
      [
        "P3 sales_history-rejected",
        null,
        "county=completed/1 sales_history=rejected/1 tax=completed/1",
      ],
      [
        "P5 county-skipped",
        "deleted",
        "county=skipped/1 sales_history=completed/1 tax=completed/1",
      ],
      [
        "P6 sales_history-blocked",
        null,
        "county=completed/1 sales_history=blocked/1 tax=completed/1",
      ],
      ["P7", null, "county=completed/1 sales_history=ready/0 tax=completed/1"],
    ],
  );
  const [failed] = all(
    "SELECT retry_attempt, next_retry_at - updated_at, last_error FROM steps WHERE status = 'failed'",
  );
  assert.equal(failed[0], 1);
  assert.ok(Math.abs(Number(failed[1]) - 3600000) < 1000);
  assert.match(String(failed[2]), /transient error/);
  // Rows still to fetch: one failed, one interrupted and one never tried.
  assert.deepEqual(
    all(
      "SELECT record_index, json_extract(row, '$.parcel_id'), attempts, last_error FROM requests ORDER BY 1",
    ),
    [
      [4, "P4 fetch-fails", 1, '{"error":"portal error"}'],
      [8, "P8 fetch-hangs", 0, null],
      [9, "P9", 0, null],
    ],
  );
  assert.deepEqual(
    all(
      "SELECT publication_group, group_concat(position, ' ' ORDER BY position) FROM publications GROUP BY 1 ORDER BY 1",
    ),
    [
      ["County", "0 1 2 3 4"],
      ["Sales History", "0 1 2"],
      ["Tax", "0 1 2 3 4"],
    ],
  );
  const [[progress]] = all("SELECT progress FROM sources");
  assert.deepEqual(JSON.parse(String(progress)), {
    sourceId: "assessor",
    mode: "direct",
    configCommit: A,
    list: "list-eec84d8a09eb",
    expected: 9,
    prepared: 6,
    listDone: false,
  });
  assert.equal(
    all("SELECT count(*) FROM county WHERE migrated_at > 0")[0][0],
    1,
  );
});

test("a joined dataset moves with its sources, snapshot and position", async (t) => {
  const node = await oldNode(t);
  const result = await node.migrate(hillsborough);
  assert.deepEqual(result.samples ?? [], []);
  assert.equal(result.state, "migrated");
  const { all } = node.open(hillsborough.fips);
  const [[sources, assembler, status, snapshot, completed, job]] = all(
    "SELECT sources, assembler, status, snapshot_counts, completed_sources, job FROM datasets",
  ).map((r) =>
    r.map((v) => (/^[[{]/.test(String(v)) ? JSON.parse(String(v)) : v)),
  );
  assert.deepEqual(sources, ["assessor", "permits"]);
  assert.equal(assembler, "by_parcel");
  assert.equal(status, "completed");
  assert.deepEqual(snapshot, { assessor: 2, permits: 2 });
  assert.deepEqual(Object.keys(completed), ["assessor", "permits"]);
  assert.equal(job.phase, "done");
  assert.deepEqual(
    all("SELECT kind, count(*) FROM records GROUP BY 1 ORDER BY 1"),
    [
      ["assembled", 4],
      ["source", 4],
    ],
  );
});

/** As if this many calls ended between saving the record and the index. */
function fallBehind(node: Awaited<ReturnType<typeof oldNode>>, steps: number) {
  for (let i = 0; i < steps; i++) {
    let id = "";
    const done = (r: Json) =>
      Object.keys(r).find((key) => r[key] === "completed");
    node.edit(
      "DatasetTracker",
      "recState:%",
      (r) => {
        id = done(r)!;
        r[id] = "running";
      },
      (r) => !!done(r),
    );
    node.edit("DatasetTracker", "counts", ({ transforms }) => {
      transforms[id].completed--;
      transforms[id].running++;
    });
  }
}

test("the index may be behind by one step per transform", async (t) => {
  const node = await oldNode(t);
  fallBehind(node, 3);
  const result = await node.migrate();
  assert.deepEqual(result.samples ?? [], []);
  assert.equal(result.state, "migrated");
});

// What the previous release can leave: any phase, any optional field.
for (const [name, job, assembly] of [
  ["staging", { phase: "stage", sourceIdx: 1, sourceOffset: 25 }],
  ["building again", { phase: "stage", rebuildAttempts: 2, blockedUntil: 9 }],
  ["joining", { phase: "assemble", commitRetries: 1, lastError: "x" }],
  // Its records are stored before the job counts them.
  ["storing", { phase: "commit", committedRecords: 0, scratchFailed: true }],
  ["acknowledging", { phase: "ack", ackSourceIdx: 1, ackOffset: 25 }],
  ["failed", { phase: "failed", lastError: "x" }, { status: "failed" }],
  ["waiting", { runId: undefined, phase: undefined }, { status: "failed" }],
] as [string, Json, Json?][])
  test(`a join stopped while ${name} moves exactly`, async (t) => {
    const node = await oldNode(t);
    let expected: Json;
    node.edit("DatasetAssembler", "job", (old) => {
      expected = JSON.parse(JSON.stringify({ ...old, ...job }));
      return expected;
    });
    const running = !assembly && job.phase !== "ack";
    node.edit("DatasetTracker", "assembly", (old) =>
      Object.assign(old, running ? { status: "running" } : assembly),
    );
    const result = await node.migrate(hillsborough);
    assert.deepEqual(result.samples ?? [], []);
    assert.equal(result.state, "migrated");
    const { all } = node.open(hillsborough.fips);
    const [row] = all("SELECT job, status, snapshot_counts FROM datasets");
    assert.deepEqual(JSON.parse(String(row[0])), expected);
    assert.equal(
      row[1],
      running ? "running" : (assembly?.status ?? "completed"),
    );
    assert.deepEqual(JSON.parse(String(row[2])), { assessor: 2, permits: 2 });
    // Joins page by this order, so the times are those of the old records.
    const old = fixture.state
      .filter((r) => r.service_name === "InputArchive")
      .map((r) => JSON.parse(r.value_utf8))
      .filter((r) => r.county.fips === hillsborough.fips);
    assert.deepEqual(
      all("SELECT archive_id, registered_at FROM records ORDER BY 1"),
      old.map((r) => [r.archiveId, r.registeredAt]).sort(),
    );
    assert.deepEqual(
      all("SELECT archive_id, consumer_id FROM steps ORDER BY 1, 2"),
      old
        .flatMap((r) => Object.keys(r.consumers).map((c) => [r.archiveId, c]))
        .sort(),
    );
  });

test("records of the same moment may have been joined in another order", async (t) => {
  const node = await oldNode(t);
  let first: unknown;
  node.edit("DatasetTracker", "srcRef:permits:0", (id) => void (first = id));
  node.edit("DatasetTracker", "srcRef:permits:1", (id) => {
    node.edit("DatasetTracker", "srcRef:permits:0", () => id);
    return first;
  });
  assert.equal((await node.migrate(hillsborough)).state, "migrated");
});

test("leftover calls of this county are stopped first, and no others", async (t) => {
  const node = await oldNode(t);
  const cleanupKey = fixture.state.find(
    (r) =>
      r.service_name === "InputArchive" && r.value_utf8.includes('"04021"'),
  )!.service_key;
  const add = node.admin.prepare(
    "INSERT INTO sys_invocation VALUES (?, ?, ?, ?, ?, NULL)",
  );
  const call = (
    id: string,
    service: string,
    key: string,
    handler: string,
    status = "pending",
  ) => add.run(id, service, key, handler, status);
  call("fetch", "SourceWorker", "pinal~assessor", "advance", "running");
  call("wake", "TransformWorker", `04021~parcel_detail~tax~${A}`, "wake");
  call(
    "later",
    "TransformWorker",
    `04021~parcel_detail~tax~${A}`,
    "wake",
    "scheduled",
  );
  call("join", "DatasetAssembler", `04021~x~${A}`, "run", "suspended");
  call(
    "track",
    "DatasetTracker",
    `04021~parcel_detail~${A}`,
    "setTransformStatus",
  );
  call("output", "PublicationHandoff", "04021~tax", "recordOutput");
  call("clean", "InputCleanup", cleanupKey, "cleanup");
  call("record", "InputArchive", cleanupKey, "setConsumerStatus");
  call("publish", "SharedPublisher", "04021~tax", "nudge", "scheduled");
  call("publish-now", "SharedPublisher", "04021~county", "nudge");
  // These stay.
  call("read", "SourceWorker", "pinal~assessor", "status", "running");
  call("other", "SourceWorker", "hillsborough~assessor", "advance", "running");
  call("legacy", "SourceWorker", "pinal-mortgage~assessor", "advance");
  call("other-wake", "TransformWorker", `12057~parcel_detail~tax~${B}`, "wake");
  call("other-clean", "InputCleanup", "s-" + "0".repeat(64), "cleanup");
  call("fleet", "HarvestFleet", "testnode", "reconcile", "running");
  call("this", "CountyDatabase", "04021", "migrate", "running");

  assert.equal((await node.migrate()).state, "migrated");
  assert.deepEqual(
    node.admin
      .prepare("SELECT id FROM sys_invocation WHERE status <> 'completed'")
      .all()
      .map((r) => r.id),
    ["read", "other", "legacy", "other-wake", "other-clean", "fleet", "this"],
  );
});

test("a renamed county goes on from the progress of its present name", async (t) => {
  for (const [name, expected] of [
    ["pinal", 9],
    ["pinal-az", 77],
  ] as const) {
    const node = await oldNode(t);
    // The release before began again under this name, at the same version.
    node.admin.exec(`INSERT INTO state
      SELECT service_name, replace(service_key, 'pinal~', 'pinal-az~'), 'plan:pinal-az', value_utf8
        FROM state WHERE key = 'plan:pinal'
      UNION ALL SELECT service_name, 'pinal-az~assessor', key, json_set(value_utf8, '$.expected', 77)
        FROM state WHERE service_key = 'pinal~assessor'`);
    const folder = join(node.root, "prepare-sources/pinal");
    await cp(folder, folder + "-az", { recursive: true });

    const result = await node.migrate(pinal, name);
    assert.deepEqual(result.samples ?? [], []);
    assert.equal(result.state, "migrated");
    assert.equal(result.counts?.requests, 3);
    assert.deepEqual(
      node.open().all("SELECT progress ->> 'expected' FROM sources"),
      [[expected]],
    );
  }
});

test("a leftover call that ends by itself is not a problem", async (t) => {
  const node = await oldNode(t);
  const add = node.admin.prepare(
    "INSERT INTO sys_invocation VALUES (?, 'TransformWorker', ?, 'wake', 'running', NULL)",
  );
  add.run("ended", `04021~parcel_detail~tax~${A}`);
  add.run("forgotten", `04021~parcel_detail~tax~${A}`);
  node.beforeKill((id) => {
    if (id === "ended")
      node.admin.exec(
        "UPDATE sys_invocation SET status = 'completed' WHERE id = 'ended'",
      );
    else node.admin.exec("DELETE FROM sys_invocation WHERE id = 'forgotten'");
  });
  assert.equal((await node.migrate()).state, "migrated");
});

test("an unreadable record does not stop another county's calls", async (t) => {
  const node = await oldNode(t);
  const other = "s-" + "0".repeat(64);
  node.admin
    .exec(`INSERT INTO state VALUES ('InputArchive', '${other}', 'record', NULL);
    INSERT INTO sys_invocation VALUES ('c', 'InputCleanup', '${other}', 'cleanup', 'running', NULL)`);
  await assert.rejects(node.migrate(), /Unreadable value/);
  assert.equal(
    node.admin.prepare("SELECT status FROM sys_invocation").get()!.status,
    "running",
  );
});

test("a publisher at work is waited for, and nothing is copied meanwhile", async (t) => {
  const node = await oldNode(t);
  node.admin.exec(
    "INSERT INTO sys_invocation VALUES ('p', 'SharedPublisher', '04021~tax', 'run', 'running', NULL)",
  );
  const result = await node.migrate();
  assert.equal(result.state, "waiting");
  assert.match(result.reason!, /publish/i);
  const { all } = node.open();
  assert.equal(all("SELECT count(*) FROM records")[0][0], 0);

  // The old version's journal does not fit the new code: it can never go on.
  node.admin.exec(
    "UPDATE sys_invocation SET status = 'backing-off', last_failure_error_code = 'RT0016'",
  );
  assert.equal((await node.migrate()).state, "migrated");
});

test("a publisher that failed too often to say so is stopped", async (t) => {
  const node = await oldNode(t);
  // After a few failures Restate only says "ready", for a stuck call too.
  // One that is really at work always says "running".
  node.admin.exec(
    "INSERT INTO sys_invocation VALUES ('p', 'SharedPublisher', '04021~tax', 'run', 'ready', NULL)",
  );
  let looks = 0;
  node.beforeQuery((sql) => {
    if (sql.includes("sys_invocation") && looks < 4)
      node.admin.exec(
        `UPDATE sys_invocation SET status = '${++looks === 3 ? "running" : "ready"}'`,
      );
  });
  // One look is not enough: it may be about to start.
  assert.equal((await node.migrate()).state, "waiting");
  assert.equal((await node.migrate()).state, "migrated");
});

test("the old stores are only read", async (t) => {
  const node = await oldNode(t);
  // A join continues from its scratch files.
  const page =
    "assembly-work/12057/b/x/asm-1/manifest-pages/0000-000000000.json";
  await mkdir(dirname(join(node.root, page)), { recursive: true });
  await writeFile(join(node.root, page), "[]");
  const old = async () => {
    const files: Record<string, string> = {};
    for (const name of [...Object.keys(fixture.files), page])
      files[name] = await readFile(join(node.root, name), "utf8");
    return { files, state: node.admin.prepare("SELECT * FROM state").all() };
  };
  const before = await old();
  assert.equal((await node.migrate()).state, "migrated");
  assert.equal((await node.migrate(hillsborough)).state, "migrated");
  assert.deepEqual(await old(), before);
});

test("a call that arrives during the copy delays the marker", async (t) => {
  const node = await oldNode(t);
  node.beforeQuery((sql) => {
    if (!sql.includes("'DatasetTracker' AND")) return;
    node.beforeQuery(() => {});
    node.admin.exec(
      "INSERT INTO sys_invocation VALUES ('late', 'SourceWorker', 'pinal~assessor', 'advance', 'pending', NULL)",
    );
  });
  assert.equal((await node.migrate()).state, "waiting");
  const { all } = node.open();
  assert.equal(all("SELECT migrated_at FROM county")[0][0], null);
  assert.equal((await node.migrate()).state, "migrated");
});

test("a migrated county is never touched again", async (t) => {
  const node = await oldNode(t);
  await node.migrate();
  const { all } = node.open();
  const before = all("SELECT * FROM steps");
  node.admin.exec("DELETE FROM state");
  node.admin.exec(
    "INSERT INTO sys_invocation VALUES ('new', 'SourceWorker', 'pinal~assessor', 'advance', 'running', NULL)",
  );
  assert.equal((await node.migrate()).state, "migrated");
  assert.deepEqual(all("SELECT * FROM steps"), before);
  assert.equal(
    node.admin.prepare("SELECT status FROM sys_invocation").get()!.status,
    "running",
  );
});

test("a county without old progress is marked at once", async (t) => {
  const node = await oldNode(t);
  const lee = {
    state: "FL",
    county: "lee",
    scriptCounty: "lee",
    fips: "12071",
  };
  assert.equal((await node.migrate(lee)).state, "migrated");
  const { all } = node.open("12071");
  assert.deepEqual(
    all("SELECT fips, state, county, script_county FROM county"),
    [["12071", "FL", "lee", "lee"]],
  );
});

type OldNode = Awaited<ReturnType<typeof oldNode>>;
const row = (parcel: string) => (r: Json) => r.row?.includes(`"${parcel}`);
const run = PINAL_SOURCE + "list-eec84d8a09eb/";

async function editFile(path: string, change: (value: Json) => void) {
  const value = JSON.parse(await readFile(path, "utf8"));
  change(value);
  await writeFile(path, JSON.stringify(value));
}

// One changed or missing item per store: none may pass unnoticed.
const damage: [
  what: string,
  store: string,
  problem: RegExp,
  county: typeof pinal,
  damage: (node: OldNode) => unknown,
][] = [
  [
    "a lost record",
    "DatasetTracker",
    /has no record/,
    pinal,
    (n) => n.edit("InputArchive", "record", () => null, row("P7")),
  ],
  [
    "a record with a new field",
    "InputArchive",
    /unknown field colour/,
    pinal,
    (n) =>
      n.edit(
        "InputArchive",
        "record",
        (r) => void (r.colour = "red"),
        row("P7"),
      ),
  ],
  [
    "a record from another county name",
    "InputArchive",
    /differs in county/,
    pinal,
    (n) =>
      n.edit(
        "InputArchive",
        "record",
        (r) => void (r.county.county = "pima"),
        row("P7"),
      ),
  ],
  [
    "a completed step without its output",
    "InputArchive",
    /has no output/,
    pinal,
    (n) =>
      n.edit(
        "InputArchive",
        "record",
        (r) => {
          r.consumers["transform:parcel_detail:sales_history"].status =
            "completed";
        },
        row("P7"),
      ),
  ],
  [
    "a lost index entry",
    "DatasetTracker",
    /number of records/,
    pinal,
    (n) => n.edit("DatasetTracker", "rec:3", () => null),
  ],
  [
    "a lost record state",
    "DatasetTracker",
    /number of records/,
    pinal,
    (n) => n.edit("DatasetTracker", "recState:%", () => null),
  ],
  [
    "a changed record state",
    "DatasetTracker",
    /differs in status/,
    pinal,
    (n) =>
      n.edit(
        "DatasetTracker",
        "recState:%",
        (r) => void (r.sales_history = "completed"),
        (r) => r.sales_history === "ready",
      ),
  ],
  [
    "changed totals",
    "DatasetTracker",
    /differs in totals/,
    pinal,
    (n) =>
      n.edit(
        "DatasetTracker",
        "counts",
        (r) => void (r.transforms.tax.completed += 3),
      ),
  ],
  [
    "a lost dataset description",
    "DatasetTracker",
    /missing meta/,
    pinal,
    (n) => n.edit("DatasetTracker", "meta", () => null),
  ],
  [
    "a lost source input",
    "DatasetTracker",
    /inputs from permits/,
    hillsborough,
    (n) => n.edit("DatasetTracker", "srcRef:permits:0", () => null),
  ],
  [
    "a lost assembly",
    "DatasetTracker",
    /missing assembly/,
    hillsborough,
    (n) => n.edit("DatasetTracker", "assembly", () => null),
  ],
  [
    "a new assembly field",
    "DatasetTracker",
    /unknown field pace/,
    hillsborough,
    (n) => n.edit("DatasetTracker", "assembly", (r) => void (r.pace = 1)),
  ],
  [
    "an assembly job without a dataset",
    "DatasetAssembler",
    /has no dataset/,
    pinal,
    (n) =>
      n.admin.exec(
        `INSERT INTO state VALUES ('DatasetAssembler', '04021~x~${A}', 'job', '{}')`,
      ),
  ],
  [
    "a retry of an unknown record",
    "TransformWorker",
    /has no record/,
    pinal,
    (n) =>
      n.edit(
        "TransformWorker",
        "state",
        (r) => void (r.retries[0].archiveId = "s-0"),
        (r) => r.retries.length > 0,
      ),
  ],
  [
    "a lost output",
    "PublicationHandoff",
    /has no output/,
    pinal,
    (n) => n.edit("PublicationHandoff", "work:%", () => null),
  ],
  [
    "a lost output position",
    "PublicationHandoff",
    /differs in totals/,
    pinal,
    (n) => n.edit("PublicationHandoff", "pinWork:%:1", () => null),
  ],
  [
    "a lost slot",
    "PublicationHandoff",
    /differs in totals/,
    pinal,
    (n) => n.edit("PublicationHandoff", "slot:%", () => null),
  ],
  [
    "a changed output count",
    "PublicationHandoff",
    /differs in totals/,
    pinal,
    (n) =>
      n.edit("PublicationHandoff", "meta", (r) => void (r.totalWorks -= 2)),
  ],
  [
    "an output of an unfinished step",
    "PublicationHandoff",
    /no completed step/,
    pinal,
    (n) =>
      n.edit(
        "PublicationHandoff",
        "work:%",
        (r) => void (r.lineage.inputArchiveId = "s-0"),
      ),
  ],
  [
    "lost source progress",
    "SourceWorker",
    /missing progress/,
    pinal,
    (n) =>
      n.edit(
        "SourceWorker",
        "rev:%",
        () => null,
        (r) => r.expected === 9,
      ),
  ],
  [
    "a lost input ZIP",
    "ZIP",
    /missing/,
    pinal,
    (n) =>
      rm(join(n.root, "artifacts/v1/04021", A, "sources"), { recursive: true }),
  ],
  [
    "a cut-off output ZIP",
    "ZIP",
    /differs in size/,
    pinal,
    (n) =>
      writeFile(
        join(
          n.root,
          Object.keys(fixture.files).find(
            (f) => f.includes("04021") && f.includes("/transforms/"),
          )!,
        ),
        "x",
      ),
  ],
  [
    "a listed row without a record",
    "prepare-sources",
    /has no record/,
    pinal,
    (n) =>
      appendFile(
        join(n.root, PINAL_SOURCE, ".completed/list-fetched.jsonl"),
        '{"parcel_id":"P10"}\n',
      ),
  ],
  [
    "lost rows",
    "prepare-sources",
    /lost rows/,
    pinal,
    (n) => writeFile(join(n.root, run, "rows.jsonl"), '{"parcel_id":"P1"}\n'),
  ],
  [
    "a record under another id",
    "InputArchive",
    /differs in id/,
    pinal,
    (n) =>
      n.edit(
        "InputArchive",
        "record",
        (r) => void (r.archiveId = "s-0"),
        row("P7"),
      ),
  ],
  [
    "a step under another id",
    "InputArchive",
    /differs in id/,
    pinal,
    (n) =>
      n.edit(
        "InputArchive",
        "record",
        (r) => {
          r.consumers["transform:parcel_detail:tax"].consumerId = "x";
        },
        row("P7"),
      ),
  ],
  [
    "a source input without a record",
    "DatasetTracker",
    /has no record/,
    hillsborough,
    (n) => n.edit("DatasetTracker", "srcRef:permits:0", () => "s-0"),
  ],
  [
    "an index far behind the records",
    "DatasetTracker",
    /differs in status/,
    pinal,
    (n) => fallBehind(n, 4),
  ],
  [
    "a lost index",
    "DatasetTracker",
    /every transform step/,
    pinal,
    (n) =>
      n.admin.exec("DELETE FROM state WHERE service_name = 'DatasetTracker'"),
  ],
  [
    "a fetched row without a record",
    "prepare-sources",
    /has no record/,
    pinal,
    (n) =>
      editFile(join(n.root, run, "progress.json"), (p) => void (p.next = 9)),
  ],
];
for (const [what, store, problem, county, apply] of damage)
  test("the migration stops at " + what, async (t) => {
    const node = await oldNode(t);
    await apply(node);
    const result = await node.migrate(county);
    assert.equal(result.state, "failed");
    assert.ok(result.differences! > 0);
    assert.ok(
      result.samples!.some((s) => s.store === store && problem.test(s.problem)),
      JSON.stringify(result.samples),
    );
    // Ids and field names only.
    assert.doesNotMatch(JSON.stringify(result), /P\d|parcel_id/);
    const { all } = node.open(county.fips);
    assert.equal(all("SELECT migrated_at FROM county")[0][0], null);
  });

test("an entry the old release never wrote stops the migration", async (t) => {
  const node = await oldNode(t);
  for (const [service, key] of [
    ["DatasetAssembler", "04021~x"],
    ["DatasetTracker", `04021~parcel_detail~${A}`],
    ["TransformWorker", "04021~x"],
    ["PublicationHandoff", "04021~tax"],
    ["SourceWorker", "pinal~assessor"],
  ])
    node.admin.exec(
      `INSERT INTO state VALUES ('${service}', '${key}', 'surprise', '1')`,
    );
  const { samples } = await node.migrate();
  assert.deepEqual(
    samples!.map((s) => `${s.store} ${s.problem}`),
    [
      "DatasetAssembler unknown entry",
      "DatasetTracker unknown entry",
      "TransformWorker unknown entry",
      "PublicationHandoff unknown entry",
      "SourceWorker unknown entry",
    ],
  );
});

test("an answer that Restate cuts off is not taken for the whole", async (t) => {
  const node = await oldNode(t);
  node.cutAnswers();
  await assert.rejects(node.migrate(), /cut off/);
});

test("stray files between the source folders do not matter", async (t) => {
  const node = await oldNode(t);
  for (const dir of ["prepare-sources/pinal", "prepare-sources/pinal/assessor"])
    await writeFile(join(node.root, dir, ".DS_Store"), "x");
  assert.equal((await node.migrate()).state, "migrated");
});

test("a value that cannot be read stops the migration without showing it", async (t) => {
  const node = await oldNode(t);
  node.admin.exec(
    `UPDATE state SET value_utf8 = '{"fips":"04021" P7 secret' WHERE service_name = 'InputArchive' AND value_utf8 LIKE '%P7%'`,
  );
  await assert.rejects(node.migrate(), (e: Error) => {
    assert.match(e.message, /Invalid JSON in InputArchive/);
    assert.doesNotMatch(e.message, /P7|secret/);
    return true;
  });
  // Nothing half-copied stays behind, and a repaired store migrates.
  const { all } = node.open();
  assert.equal(all("SELECT count(*) FROM county")[0][0], 0);
});

test("a repaired county migrates on the next attempt", async (t) => {
  const node = await oldNode(t);
  node.edit(
    "DatasetTracker",
    "counts",
    (r) => void (r.transforms.tax.completed += 3),
  );
  assert.equal((await node.migrate()).state, "failed");
  node.edit(
    "DatasetTracker",
    "counts",
    (r) => void (r.transforms.tax.completed -= 3),
  );
  assert.equal((await node.migrate()).state, "migrated");
});

test("the second reading catches what changed after the copy", async (t) => {
  const node = await oldNode(t);
  const addRevision = (commit: string) =>
    node.admin.exec(
      `INSERT INTO state VALUES ('SourceWorker', 'pinal~assessor', 'rev:${commit}', '{}')`,
    );
  addRevision(B);
  let readings = 0;
  node.beforeQuery((sql) => {
    if (!sql.includes("= 'InputArchive' AND") || sql.includes("sys_inv"))
      return;
    if (++readings !== 2) return;
    node.edit(
      "InputArchive",
      "record",
      (r) => {
        r.consumers["transform:parcel_detail:sales_history"].attempts = 7;
      },
      row("P7"),
    );
    node.admin.exec(`DELETE FROM state WHERE key = 'rev:${B}'`);
    addRevision("c".repeat(40));
  });
  const { state, samples } = await node.migrate();
  assert.equal(state, "failed");
  assert.deepEqual(
    samples!.map((s) => `${s.store}: ${s.problem}`),
    [
      "sources: missing from the database",
      "sources: not in the old progress",
      "steps: differs in attempts",
    ],
  );
});

test("interrupted work is settled by rule", async (t) => {
  const node = await oldNode(t);
  const sales = "transform:parcel_detail:sales_history";
  // Running when stopped: ready again. The index had not noted it yet.
  node.edit(
    "InputArchive",
    "record",
    (r) => {
      r.consumers[sales].status = "running";
      r.consumers[sales].attempts = 1;
    },
    row("P7"),
  );
  // The output was saved, the step was not.
  node.edit(
    "InputArchive",
    "record",
    (r) => {
      r.consumers["transform:parcel_detail:county"].status = "running";
      delete r.consumers["transform:parcel_detail:county"].completedAt;
    },
    row("P6"),
  );
  node.edit(
    "DatasetTracker",
    "recState:%",
    (r) => void (r.county = "running"),
    (r) => r.sales_history === "blocked",
  );
  node.edit("DatasetTracker", "counts", (r) => {
    r.transforms.county.completed--;
    r.transforms.county.running++;
  });
  // The ZIP was being deleted: once already gone, once still there.
  node.edit(
    "InputArchive",
    "record",
    (r) => {
      r.cleanup = {
        phase: "deleting",
        attempt: 2,
        lastError: "busy",
        updatedAt: 5,
      };
    },
    row("P1"),
  );
  // Its cleanup had not begun.
  node.edit(
    "InputArchive",
    "record",
    (r) => {
      delete r.cleanup;
      r.archive.bytes = 3;
    },
    row("P5"),
  );
  const p5 = JSON.parse(
    fixture.state.find((r) => r.value_utf8.includes("P5"))!.value_utf8,
  );
  await writeFile(join(node.root, p5.archive.location), "zip");
  // The last output had been saved without its position.
  node.edit("PublicationHandoff", `pinWork:%:4`, () => null);
  node.edit("PublicationHandoff", `pinCount:%`, () => 4);
  node.edit("PublicationHandoff", `meta`, (r) => void r.totalWorks--);

  const result = await node.migrate();
  assert.deepEqual(result.samples ?? [], []);
  assert.equal(result.state, "migrated");
  const { all } = node.open();
  const step = (parcel: string, transform: string) =>
    all(`SELECT status, attempts, completed_at IS NOT NULL FROM steps JOIN records USING (archive_id)
      WHERE row LIKE '%"${parcel}%' AND transform_id = '${transform}'`)[0];
  assert.deepEqual(step("P7", "sales_history"), ["ready", 1, 0]);
  assert.deepEqual(step("P6", "county"), ["completed", 1, 1]);
  assert.deepEqual(
    all(
      "SELECT cleanup_phase, cleanup_attempt, cleanup_already_missing, cleanup_error, cleanup_retry_at FROM records WHERE row LIKE '%P1%' OR row LIKE '%P5%' ORDER BY record_index",
    ),
    [
      ["deleted", 2, 1, null, null],
      ["deleting", null, null, null, null],
    ],
  );
  assert.deepEqual(
    all(
      "SELECT position FROM publications WHERE publication_group = 'County' ORDER BY 1",
    ).flat(),
    [0, 1, 2, 3, 4],
  );
});

test("rows fetched but not yet saved become records", async (t) => {
  const node = await oldNode(t);
  const pending = join(node.root, PINAL_SOURCE, "pending-handoff.json");
  const prepared = (index: string) =>
    join(node.root, run, "prepared", index + ".zip");
  const listId = "list-eec84d8a09eb";
  await mkdir(dirname(prepared("0008")), { recursive: true });
  await writeFile(prepared("0008"), "eight");
  // 8 waits with its ZIP, 9 has lost it.
  await writeFile(
    pending,
    JSON.stringify([
      {
        runId: listId,
        recordIndex: 8,
        row: '{"parcel_id":"P8 fetch-hangs"}',
        archivePath: prepared("0008"),
      },
      {
        runId: listId,
        recordIndex: 9,
        row: '{"parcel_id":"P9"}',
        archivePath: prepared("0009"),
        expected: { sha256: "0".repeat(64), bytes: 4 },
      },
    ]),
  );
  await editFile(
    join(node.root, run, "progress.json"),
    (p) => void (p.next = 9),
  );

  const result = await node.migrate();
  assert.deepEqual(result.samples ?? [], []);
  assert.equal(result.state, "migrated");
  const { all } = node.open();
  const [[location, bytes, steps]] = all(
    `SELECT location, bytes, (SELECT group_concat(consumer_id || '=' || status, ' ' ORDER BY consumer_id) FROM steps WHERE steps.archive_id = records.archive_id)
      FROM records WHERE record_index = 8`,
  );
  assert.equal(
    await readFile(join(node.root, String(location)), "utf8"),
    "eight",
  );
  assert.equal(bytes, 5);
  assert.equal(
    steps,
    "transform:parcel_detail:county=ready transform:parcel_detail:sales_history=ready transform:parcel_detail:tax=ready",
  );
  assert.deepEqual(
    all("SELECT record_index, attempts FROM requests ORDER BY 1"),
    [
      [4, 1],
      [9, 0],
    ],
  );
  // The old files are left as they were.
  assert.ok(existsSync(prepared("0008")));
  assert.equal(JSON.parse(await readFile(pending, "utf8")).length, 2);
});

test("a ZIP fetched just before the stop is kept too", async (t) => {
  const node = await oldNode(t);
  await editFile(join(node.root, run, "progress.json"), (p) =>
    Object.assign(p, { next: 8, ready: 8 }),
  );
  await writeFile(join(node.root, run, "records/0008.zip"), "eight");
  assert.equal((await node.migrate()).state, "migrated");
  const { all } = node.open();
  assert.deepEqual(
    all("SELECT record_index FROM requests ORDER BY 1").flat(),
    [4, 9],
  );
  assert.equal(
    all("SELECT count(*) FROM records WHERE record_index = 8")[0][0],
    1,
  );
});

test("a failed row keeps its retry time, and closed runs are left alone", async (t) => {
  const node = await oldNode(t);
  node.edit(
    "SourceWorker",
    "rev:%",
    (r) => {
      r.retries = [{ date: r.list, run: r.list, due: 12345, attempt: 3 }];
    },
    (r) => r.expected === 9,
  );
  assert.equal((await node.migrate()).state, "migrated");
  assert.deepEqual(
    node
      .open()
      .all(
        "SELECT attempts, next_retry_at FROM requests WHERE record_index = 4",
      ),
    [[3, 12345]],
  );

  const done = await oldNode(t);
  done.edit(
    "SourceWorker",
    "rev:%",
    (r) => void (r.listDone = true),
    (r) => r.expected === 9,
  );
  assert.equal((await done.migrate()).state, "migrated");
  assert.equal(done.open().all("SELECT count(*) FROM requests")[0][0], 0);

  // Finished, but the worker was stopped before it noted that.
  const finished = await oldNode(t);
  await writeFile(
    join(finished.root, PINAL_SOURCE, ".completed/list-eec84d8a09eb.json"),
    "{}",
  );
  assert.equal((await finished.migrate()).state, "migrated");
  assert.equal(finished.open().all("SELECT count(*) FROM requests")[0][0], 0);
});

test("an edited list does not ask again for rows it already has", async (t) => {
  const node = await oldNode(t);
  await cp(join(node.root, run), join(node.root, PINAL_SOURCE, "list-new"), {
    recursive: true,
  });
  await editFile(join(node.root, PINAL_SOURCE, "list-new/progress.json"), (p) =>
    Object.assign(p, { next: 0, failed: [] }),
  );
  node.edit(
    "SourceWorker",
    "rev:%",
    (r) => void (r.list = "list-new"),
    (r) => r.expected === 9,
  );
  assert.equal((await node.migrate()).state, "migrated");
  assert.deepEqual(
    node.open().all("SELECT run_id, record_index, attempts FROM requests"),
    [
      ["list-new", 4, 0],
      ["list-new", 8, 0],
      ["list-new", 9, 0],
    ],
  );
});

const D = "d".repeat(40);
const PINAL_NEXT = PINAL_SOURCE.replace(A, D);

/**
 * Pinal switched by hand from version A to D: its folders were copied, its
 * records stayed under A. D went on with the same list and fetched six more.
 */
async function switchedNode(t: TestContext) {
  const node = await oldNode(t);
  const listed = join(node.root, run);
  const more = [10, 11, 12, 13, 14, 15].map((i) => `{"parcel_id":"P${i}"}\n`);
  await appendFile(join(listed, "rows.jsonl"), more.join(""));
  await editFile(join(listed, "progress.json"), (p) => {
    p.list.count = 15;
    p.failed[0].error = `cannot open ${listed}records/0004.json`;
  });
  await cp(join(node.root, PINAL_SOURCE), join(node.root, PINAL_NEXT), {
    recursive: true,
  });
  await editFile(
    join(node.root, run.replace(A, D), "progress.json"),
    (p) => void (p.next = 13),
  );

  // What D added is what A had, for other rows and under other ids.
  const rows = node.admin
    .prepare(
      "SELECT * FROM state WHERE service_key LIKE '04021~%' OR value_utf8 LIKE '%\"fips\":\"04021\"%' OR service_key = 'pinal~assessor'",
    )
    .all() as Fixture["state"];
  const ids = new Map([[A, D]]);
  const fetched: string[] = [];
  for (const { service_name, value_utf8 } of rows) {
    if (service_name !== "InputArchive") continue;
    const { archiveId, recordKey, sourceId, runId } = JSON.parse(value_utf8);
    const recordIndex = 8 + fetched.length;
    const row = [
      '{"parcel_id":"P8 fetch-hangs"}',
      '{"parcel_id":"P9"}',
      ...more.map((r) => r.trim()),
    ][fetched.length];
    fetched.push(row);
    ids.set(recordKey, sourceRecordKey({ sourceId, row }));
    ids.set(
      archiveId,
      sourceArchiveKey({
        fips: pinal.fips,
        configCommit: D,
        sourceId,
        runId,
        recordIndex,
      }),
    );
  }
  // Outputs and their slots: any other id will do.
  const renamed = (text: string) =>
    text
      .replace(/[ot]-([0-9a-f]{64})/g, (id) => id.slice(0, -4) + "c0de")
      .replace(/a{40}|[rs]-[0-9a-f]{64}/g, (id) => ids.get(id) ?? id);
  let added = 0;
  const add = node.admin.prepare("INSERT INTO state VALUES (?, ?, ?, ?)");
  for (const { service_name, service_key, key, value_utf8 } of rows) {
    if (service_name === "HarvestFleet" || key === "status") continue;
    const value = JSON.parse(renamed(value_utf8));
    let name = renamed(key);
    if (service_name === "InputArchive") {
      value.recordIndex = 8 + added;
      value.row = fetched[added++];
    }
    if (service_name === "SourceWorker") value.prepared = 12;
    if (service_name === "PublicationHandoff") {
      const [family, id] = name.split(":");
      if (name === "meta") continue;
      if (family === "slotIdx") {
        const { value_utf8: meta } = rows.find(
          (r) => r.service_key === service_key && r.key === "meta",
        )!;
        name = `slotIdx:${JSON.parse(meta).slotCount + Number(id)}`;
      }
    }
    add.run(service_name, renamed(service_key), name, JSON.stringify(value));
  }
  node.admin.exec(`UPDATE state SET value_utf8 = json_set(value_utf8,
      '$.slotCount', 2 * (value_utf8 ->> '$.slotCount'),
      '$.totalWorks', 2 * (value_utf8 ->> '$.totalWorks'))
    WHERE service_name = 'PublicationHandoff' AND service_key LIKE '04021~%' AND key = 'meta'`);
  node.edit(
    "HarvestFleet",
    "plan:pinal",
    ({ plan }) => void (plan.configCommit = D),
  );
  for (const name of Object.keys(fixture.files))
    if (name.startsWith("artifacts/v1/04021/"))
      await cp(join(node.root, name), join(node.root, renamed(name)));
  return node;
}

test("a county switched to a copied version keeps what the old one fetched", async (t) => {
  const node = await switchedNode(t);
  const result = await node.migrate();
  assert.deepEqual(result.samples ?? [], []);
  assert.equal(result.state, "migrated");
  assert.deepEqual(result.counts, {
    county: 1,
    sources: 2,
    requests: 3,
    records: 12,
    steps: 36,
    datasets: 0,
    publications: 26,
  });
  const { all } = node.open();
  assert.deepEqual(
    all(
      "SELECT config_commit, record_index, attempts FROM requests ORDER BY 2",
    ),
    [
      [D, 4, 1],
      [D, 14, 0],
      [D, 15, 0],
    ],
  );
  assert.match(
    String(all("SELECT last_error FROM requests WHERE attempts")[0]),
    new RegExp(A),
  );
  for (const [table, rows] of [
    ["records", 6],
    ["publications", 13],
    ["steps WHERE status = 'rejected' AND reason = 'BAD_ROW'", 1],
  ])
    assert.deepEqual(
      all(`SELECT config_commit, count(*) FROM ${table} GROUP BY 1 ORDER BY 1`),
      [
        [A, rows],
        [D, rows],
      ],
    );
});

test("a fetched row of a switched county must have a record somewhere", async (t) => {
  const node = await switchedNode(t);
  await editFile(
    join(node.root, run.replace(A, D), "progress.json"),
    (p) => void (p.next = 14),
  );
  const { state, samples } = await node.migrate();
  assert.equal(state, "failed");
  assert.deepEqual(
    samples!.map(({ id, problem }) => [id, problem]),
    [["assessor~list-eec84d8a09eb~14", "has no record"]],
  );
});

test("the old version's open work counts only until the new one has begun", async (t) => {
  const node = await switchedNode(t);
  // D's progress was never saved, only its folder is there.
  node.edit("SourceWorker", "rev:" + D, () => null);
  assert.deepEqual((await node.migrate()).samples ?? [], []);
  assert.deepEqual(
    node
      .open()
      .all("SELECT config_commit, record_index FROM requests ORDER BY 2"),
    [
      [A, 4],
      [A, 14],
      [A, 15],
    ],
  );
});

test("a window open in both versions is asked for once", async (t) => {
  const node = await switchedNode(t);
  const day = "2026-12-01-recent-2026-12-02";
  // The same row was fetched by the list, but a window fetches it anew.
  for (const dir of [PINAL_SOURCE, PINAL_NEXT]) {
    await mkdir(join(node.root, dir, day), { recursive: true });
    await writeFile(
      join(node.root, dir, day, "rows.jsonl"),
      '{"parcel_id":"P1"}\n{"parcel_id":"W2"}\n',
    );
    await writeFile(
      join(node.root, dir, day, "progress.json"),
      JSON.stringify({ list: { count: 2 }, next: 0, failed: [] }),
    );
  }
  node.admin
    .exec(`UPDATE state SET value_utf8 = json_set(value_utf8, '$.recent',
      json('{"to":"2026-12-01","through":"2026-12-02"}'))
    WHERE service_key = 'pinal~assessor'`);
  assert.deepEqual((await node.migrate()).samples ?? [], []);
  assert.deepEqual(
    node
      .open()
      .all(
        "SELECT config_commit, record_index FROM requests WHERE run_id LIKE '%recent%' ORDER BY 2",
      ),
    [
      [D, 1],
      [D, 2],
    ],
  );
});

test("a ZIP that both versions still hold becomes one record", async (t) => {
  const node = await switchedNode(t);
  const runId = "list-eec84d8a09eb";
  for (const dir of [PINAL_SOURCE, PINAL_NEXT]) {
    const zip = join(node.root, dir, runId, "prepared/0014.zip");
    await mkdir(dirname(zip), { recursive: true });
    await writeFile(zip, "fourteen");
    await writeFile(
      join(node.root, dir, "pending-handoff.json"),
      JSON.stringify([
        {
          runId,
          recordIndex: 14,
          row: '{"parcel_id":"P14"}',
          archivePath: zip,
        },
      ]),
    );
  }
  assert.deepEqual((await node.migrate()).samples ?? [], []);
  assert.deepEqual(
    node
      .open()
      .all("SELECT config_commit FROM records WHERE record_index = 14"),
    [[D]],
  );
});

test("steps beyond the listed retries share the worker's timer", async (t) => {
  const node = await oldNode(t);
  node.edit(
    "TransformWorker",
    "state",
    (r) => {
      Object.assign(r, {
        retries: [],
        retryOverflow: true,
        overflowDue: 777,
        overflowAttempt: 4,
      });
    },
    (r) => r.retries.length > 0,
  );
  assert.equal((await node.migrate()).state, "migrated");
  assert.deepEqual(
    node
      .open()
      .all(
        "SELECT retry_attempt, next_retry_at FROM steps WHERE status = 'failed'",
      ),
    [[4, 777]],
  );
});

test("an output deleted after publishing is accepted only with proof", async (t) => {
  const node = await oldNode(t);
  const { location, slotId, workId } = (() => {
    const work = JSON.parse(
      fixture.state.find(
        (r) =>
          r.service_key === "04021~sales_history" && r.key.startsWith("work:"),
      )!.value_utf8,
    );
    return { ...work, location: work.archive.location };
  })();
  await rm(join(node.root, location));
  assert.equal((await node.migrate()).state, "failed");

  const dir = join(node.root, "publish-shared/04021/sales_history");
  await mkdir(dir, { recursive: true });
  const catalog = new DatabaseSync(join(dir, "catalog.sqlite"));
  t.after(() => catalog.close());
  catalog.exec(`CREATE TABLE slots (slot_id TEXT PRIMARY KEY, published_work_id TEXT);
    INSERT INTO slots VALUES ('${slotId}', '${workId}');`);
  assert.equal((await node.migrate()).state, "failed");
  catalog.exec(
    "CREATE TABLE car_builds (cid TEXT); INSERT INTO car_builds VALUES ('c')",
  );
  // A later output may have taken its place, an earlier one may not.
  const others = fixture.state
    .filter(
      (r) =>
        r.service_key === "04021~sales_history" && r.key.startsWith("work:"),
    )
    .map((r) => JSON.parse(r.value_utf8))
    .sort((a, b) => a.recordedAt - b.recordedAt);
  const publish = (work: Json) =>
    catalog.exec(`UPDATE slots SET published_work_id = '${work.workId}'`);
  catalog.exec(`DELETE FROM slots; INSERT INTO slots VALUES
    ('${others[0].slotId}', ''), ('${others[1].slotId}', '')`);
  await writeOldFiles(node.root);
  await rm(join(node.root, others[1].archive.location));
  publish(others[0]);
  assert.equal((await node.migrate()).state, "failed");
  publish(others[2]);
  assert.equal((await node.migrate()).state, "migrated");
});

/** The fleet of a node that the previous release left behind. */
async function fleetOf(t: TestContext, others = {}) {
  const node = await oldNode(t);
  const cfg = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root: node.root },
      counties: {
        pinal: {
          enabled: true,
          owner: "studio",
          ...pinalConfig(join(node.root, "list.csv")),
        },
        ...others,
      },
    }),
  );
  await writeFile(join(node.root, "list.csv"), "parcel_id\nP1\n");
  const plan = fixture.state.find((r) => r.key === "plan:pinal")!.value_utf8;
  const runtime = services(cfg, "http://127.0.0.1:1", async () => cfg, {
    admin: node.url,
    root: node.root,
    gate: openGate,
    resolve: async () => ({
      cli: async () => ({
        ok: true,
        report: toCliPlanReport(JSON.parse(plan).plan),
      }),
      version: "2.11.0-test",
    }),
    diskProbe: async () => 500 * DECIMAL_GB,
  });
  t.after(() => runtime.close());
  const h = createRuntimeHarness(
    runtime.definitions as unknown as ServiceDef[],
  );
  return {
    ...node,
    ...h,
    async reconcile() {
      h.sent.length = 0;
      await h.invoke("HarvestFleet", "studio", "reconcile");
      const status = h.stores.get("HarvestFleet::studio")!.get("status") as {
        counties: Record<string, string>;
      };
      return {
        county: status.counties.pinal,
        sent: h.sent.map((s) => s.to + "." + s.method),
      };
    },
    async sendMigrate() {
      const call = h.sent.find((s) => s.to === "CountyDatabase")!;
      h.sent.length = 0;
      await h.invoke(call.to, call.key, call.method, call.input);
      return h.invoke<MigrationStatus>("CountyDatabase", "04021", "status");
    },
  };
}

test("the fleet gives a county no work until it is migrated", async (t) => {
  const fleet = await fleetOf(t);
  // Left by a worker that was stopped, so nothing else would clear it.
  const state = new Map<string, unknown>([
    ["busy:cli:source:pinal~assessor", Number.MAX_SAFE_INTEGER],
    ["after:source:pinal~assessor", Number.MAX_SAFE_INTEGER],
    ["busy:cli:publish:04021~tax", Number.MAX_SAFE_INTEGER],
    ["busy:cli:source:other~assessor", Number.MAX_SAFE_INTEGER],
    // The previous release names its successor before it restarts into it.
    ["status", { draining: true, version: runningVersion, checkedAt: 1 }],
  ]);
  fleet.stores.set("HarvestFleet::studio", state);
  // A release that fails its first pass is rolled back: nothing has moved yet.
  assert.deepEqual(await fleet.reconcile(), { county: "migrating", sent: [] });
  // Nor in a second pass, while the supervisor may still roll it back.
  const pending = join(fleet.root, "pending");
  await writeFile(pending, runningVersion);
  const original = process.env.MINING_RELEASES;
  t.after(() => {
    if (original === undefined) delete process.env.MINING_RELEASES;
    else process.env.MINING_RELEASES = original;
  });
  process.env.MINING_RELEASES = fleet.root;
  assert.deepEqual(await fleet.reconcile(), { county: "migrating", sent: [] });
  await rm(pending);
  assert.deepEqual(await fleet.reconcile(), {
    county: "migrating",
    sent: ["CountyDatabase.migrate"],
  });
  assert.deepEqual(
    [...state.keys()].filter((k) => /^(busy|after):/.test(k)),
    ["busy:cli:source:other~assessor"],
  );

  const status = await fleet.sendMigrate();
  assert.equal(status.state, "migrated");
  assert.equal(status.counts!.records, 6);
  assert.deepEqual(
    fleet.sent.map((s) => s.to + "." + s.method),
    ["HarvestFleet.reconcile"],
  );
  const next = await fleet.reconcile();
  assert.equal(next.county, "assigned");
  assert.ok(next.sent.includes("SourceWorker.advanceBatched"));
  assert.ok(!next.sent.includes("CountyDatabase.migrate"));
});

test("a new county starts beside a disabled entry for the same place", async (t) => {
  const fleet = await fleetOf(t, {
    "pinal-mortgage": {
      enabled: false,
      owner: "studio",
      state: "AZ",
      site: "portal",
      hosts: ["portal.example"],
      prepare: { source: "portal.example", county: "pinal" },
      backfill: { startFrom: "2026-01-01", through: "2025-01-01" },
    },
  });
  fleet.admin.exec(`DELETE FROM state WHERE service_key LIKE '04021%'
    OR service_key LIKE 'pinal%' OR key = 'plan:pinal' OR value_utf8 LIKE '%"04021"%'`);
  await rm(join(fleet.root, "prepare-sources/pinal"), { recursive: true });
  const legacy = [
    "busy:cli:source:pinal-mortgage~assessor",
    "after:source:pinal-mortgage~assessor",
  ];
  const state = new Map<string, unknown>(
    legacy.map((key) => [key, Number.MAX_SAFE_INTEGER]),
  );
  fleet.stores.set("HarvestFleet::studio", state);

  await fleet.reconcile();
  await fleet.reconcile();
  assert.deepEqual(
    fleet.sent.filter((s) => s.to === "CountyDatabase").map((s) => s.key),
    ["04021"],
  );
  const status = await fleet.sendMigrate();
  assert.equal(status.state, "migrated");
  assert.deepEqual(status.counts, {
    county: 1,
    sources: 0,
    requests: 0,
    records: 0,
    steps: 0,
    datasets: 0,
    publications: 0,
  });
  assert.equal((await fleet.reconcile()).county, "assigned");
  assert.deepEqual(
    [...state.keys()].filter((key) => key.includes("pinal-mortgage")),
    legacy,
  );
});

test("a failed migration says why, holds the county and is tried again", async (t) => {
  const fleet = await fleetOf(t);
  fleet.edit(
    "DatasetTracker",
    "counts",
    (r) => void (r.transforms.tax.completed += 3),
  );
  await fleet.reconcile();
  await fleet.reconcile();
  const failed = await fleet.sendMigrate();
  assert.equal(failed.state, "failed");
  assert.equal(failed.differences, 1);
  assert.match(failed.samples![0].problem, /totals/);
  assert.equal((await fleet.reconcile()).county, "migrating");

  // Requests that piled up meanwhile do not repeat it at once.
  fleet.edit(
    "DatasetTracker",
    "counts",
    (r) => void (r.transforms.tax.completed -= 3),
  );
  assert.equal((await fleet.sendMigrate()).state, "failed");
  fleet.advanceClock(61000);
  await fleet.reconcile();
  assert.equal((await fleet.sendMigrate()).state, "migrated");
});

test("an unreadable store is reported, not thrown", async (t) => {
  const fleet = await fleetOf(t);
  fleet.admin.exec("DROP TABLE sys_invocation");
  await fleet.reconcile();
  await fleet.reconcile();
  const status = await fleet.sendMigrate();
  assert.equal(status.state, "failed");
  assert.match(status.reason!, /Restate/);
});

const restateBinary = process.env.RESTATE_SERVER;

/** A real Restate server and the files of the previous release. */
async function realNode(t: TestContext, counties: Record<string, object>) {
  const root = await mkdtemp(join(tmpdir(), "county-migration-"));
  const { port, ingress, admin } = await startRestate(t, restateBinary!, root);
  await writeOldFiles(root);
  const config = join(root, "config.yaml");
  const writeConfig = () => {
    const common = { enabled: false, owner: "testnode", retryMs: 3600000 };
    const text = JSON.stringify({
      nodeId: "testnode",
      storage: { provider: "filesystem", root },
      counties: Object.fromEntries(
        Object.entries(counties).map(([name, c]) => [
          name,
          { ...common, ...c },
        ]),
      ),
    });
    // The lists are in this folder too.
    return writeFile(
      config,
      text.replace(/"([\w-]+\.csv)"/g, (_, file) =>
        JSON.stringify(join(root, file)),
      ),
    );
  };
  const post = async (path: string, body: unknown) => {
    const res = await fetch(path, {
      method: "POST",
      headers: {
        accept: "application/json",
        "content-type": "application/json",
      },
      body: JSON.stringify(body),
    });
    assert.ok(res.ok, `${path} ${res.status} ${await res.clone().text()}`);
    return res;
  };
  return {
    root,
    port,
    ingress,
    admin,
    post,
    async ask(query: string) {
      const res = await post(admin + "/query", { query });
      return ((await res.json()) as { rows: Record<string, string>[] }).rows;
    },
    /** Starts the new version with the old state, and every county disabled. */
    async start(
      serviceOptions: ServiceOptions,
      change = (value: string) => value,
      state = fixture.state,
    ) {
      await writeConfig();
      const app = await start({
        config,
        admin,
        ingress,
        port: port + 3,
        interval: 150,
        serviceOptions: { root, ...serviceOptions },
      });
      t.after(() => app.close());
      const objects = new Map<string, Record<string, number[]>>();
      for (const r of state) {
        const id = r.service_name + "\0" + r.service_key;
        const values = objects.get(id) ?? {};
        objects.set(id, values);
        values[r.key] = [...Buffer.from(change(r.value_utf8))];
      }
      for (const [id, new_state] of objects) {
        const [service, object_key] = id.split("\0");
        await post(`${admin}/services/${service}/state`, {
          object_key,
          new_state,
        });
      }
    },
    /** Starts the counties and waits until all have moved. */
    async migrate(moved: { fips: string }[]) {
      const { counties } = await appliedSettings(config);
      const on = Object.entries(counties).map(
        ([name, c]) => [name, { ...c, enabled: true }] as const,
      );
      await changeCounties({ config, ingress }, Object.fromEntries(on));
      const status: Record<string, MigrationStatus | null> = {};
      for (const { fips } of moved)
        while (!["migrated", "failed"].includes(status[fips]?.state ?? "")) {
          await wait(100);
          const res = await fetch(`${ingress}/CountyDatabase/${fips}/status`);
          status[fips] = (await res.json()) as MigrationStatus | null;
        }
      for (const [fips, s] of Object.entries(status)) {
        assert.deepEqual(s?.samples ?? [], [], fips);
        assert.equal(s?.state, "migrated", `${fips} ${s?.reason}`);
        assert.ok(countyMigrated(root, fips));
      }
      return status;
    },
  };
}

test(
  "a real Restate server: old calls are stopped and both counties move exactly",
  { skip: !restateBinary, timeout: 180000 },
  async (t) => {
    const node = await realNode(t, {
      pinal: pinalConfig("pinal.csv"),
      hillsborough: hillsboroughConfig("assessor.csv", "permits.csv"),
    });
    const { root, port, ingress, admin, post, ask } = node;
    for (const list of ["pinal", "assessor", "permits"])
      await writeFile(join(root, list + ".csv"), "parcel_id\nP1\n");
    const plans = Object.fromEntries(
      fixture.state
        .filter((r) => r.key.startsWith("plan:"))
        .map((r) => [
          r.key.slice(5),
          JSON.parse(r.value_utf8).plan as CountyPlan,
        ]),
    );
    // The previous release, stopped with calls under way: a wake that is due
    // in an hour, for this county and for another, and a publisher at work.
    const forever = new Promise<void>(() => {});
    const began = Promise.withResolvers<void>();
    const previous = createHttp2Server(
      r.createEndpointHandler({
        services: [
          r.object({
            name: "TransformWorker",
            handlers: { wake: async (_ctx: r.ObjectContext) => {} },
          }),
          r.object({
            name: "SharedPublisher",
            handlers: {
              nudge: async (ctx: r.ObjectContext) => {
                await ctx.get("the previous release");
                await ctx.run("upload", () => {
                  began.resolve();
                  return forever;
                });
              },
            },
          }),
        ],
      }),
    );
    const sessions = new Set<ServerHttp2Session>();
    previous.on("session", (s) => sessions.add(s));
    previous.listen(port + 3, "127.0.0.1");
    await once(previous, "listening");
    await post(admin + "/deployments", {
      uri: `http://127.0.0.1:${port + 3}/`,
    });
    for (const fips of ["04021", "06067"])
      await post(
        `${ingress}/TransformWorker/${fips}~parcel_detail~tax~${A}/wake/send?delay=1h`,
        {},
      );
    await post(`${ingress}/SharedPublisher/04021~tax/nudge/send`, {});
    await began.promise;
    previous.close();
    for (const session of sessions) session.destroy();

    await node.start({
      // Fetching never ends, so nothing changes after the migration.
      gate: () => ({
        ...openGate(),
        acquire: () => new Promise<string>(() => {}),
      }),
      resolve: async () => ({
        cli: async (args) => ({
          ok: true,
          report: toCliPlanReport(plans[cliFlag(args, "--county")]),
        }),
        version: "2.11.0-local",
      }),
    });
    const unfinished = async (ids?: string[]) =>
      (
        await ask(`SELECT id, target_service_key AS key FROM sys_invocation
          WHERE status <> 'completed' AND target_handler_name IN ('wake', 'nudge')`)
      ).filter((c) => !ids || ids.includes(c.id));
    const old = await unfinished();
    assert.equal(old.length, 3);

    // The new code cannot continue the publisher. After a few attempts Restate
    // no longer says why, only that the call is "ready".
    const forgotten = `SELECT id FROM sys_invocation WHERE status = 'ready'
      AND target_service_name = 'SharedPublisher' AND last_failure_error_code IS NULL`;
    for (let seen = 0; seen < 5; await wait(100))
      seen = (await ask(forgotten)).length ? seen + 1 : 0;

    const status = await node.migrate([pinal, hillsborough]);
    assert.deepEqual(status["04021"]!.counts, {
      county: 1,
      sources: 1,
      requests: 3,
      records: 6,
      steps: 18,
      datasets: 0,
      publications: 13,
    });
    assert.deepEqual(status["12057"]!.counts, {
      county: 1,
      sources: 2,
      requests: 0,
      records: 8,
      steps: 10,
      datasets: 1,
      publications: 4,
    });
    assert.deepEqual(
      (await unfinished(old.map((c) => c.id))).map((c) => c.key.slice(0, 5)),
      ["06067"],
    );
  },
);

test(
  "the new workers finish what a migrated county had left, and only that",
  { skip: !restateBinary, timeout: 240000 },
  async (t) => {
    const joined = (id: string) => ({
      hosts: [`${id}.polk.example.org`],
      list: `polk-${id}.csv`,
      pacing,
    });
    const node = await realNode(t, {
      pinal: {
        ...pinalConfig("pinal.csv"),
        publish: { enabled: true, dryRun: false },
      },
      polk: {
        state: "FL",
        hosts: ["assessor.polk.example.org", "permits.polk.example.org"],
        dataGroups: ["County", "Tax"],
        sources: { assessor: joined("assessor"), permits: joined("permits") },
      },
    });
    // The lists of test/fixtures/old-county-capture.mjs.
    const parcels = [
      "P1",
      "P2 tax-fails",
      "P3 sales_history-rejected",
      "P4 fetch-fails",
      "P5 county-skipped",
      "P6 sales_history-blocked",
      "P7",
      "P8 fetch-hangs",
      "P9",
    ];
    const list = (name: string, rows: string[]) =>
      writeFile(join(node.root, name), ["parcel_id", ...rows, ""].join("\n"));
    await list("pinal.csv", parcels);
    for (const id of ["assessor", "permits"])
      await list(`polk-${id}.csv`, ["K1 join-hangs", "K2"]);

    // The CLI of the capture, now that the site and the scripts work again.
    const old = elephantCli(
      fileURLToPath(new URL("fixtures/old-county-cli.mjs", import.meta.url)),
    );
    const publishing = fakePublishCli(null);
    const { atlas, setPrStatus } = fakeAtlas();
    const calls: { what: string; parcel: string; at: number }[] = [];
    const parcelIn = async (path: string) =>
      (await readFile(path, "utf8")).match(/\b[PK]\d/)![0];
    const cli: Cli = async (args, timeout, env) => {
      const input =
        args[0] === "transform"
          ? cliFlag(args, "--input-zip")
          : args[1] === "fetch" && cliFlag(args, "--input");
      if (input)
        calls.push({
          what:
            args[0] === "transform" ? cliFlag(args, "--transform") : "fetch",
          parcel: await parcelIn(input),
          at: Date.now(),
        });
      else if (args[1] === "assemble")
        calls.push({ what: "join", parcel: "", at: Date.now() });
      return ["prepare", "transform"].includes(args[0])
        ? old(args, timeout, { ...env, TROUBLE_OVER: "1" })
        : publishing.cli(args, timeout, env);
    };
    const due = Date.now() + 15000;
    await node.start(
      {
        gate: openGate,
        atlas,
        resolve: async () => ({ cli, version: "2.11.0-local" }),
      },
      (value) => value.replace(/"due":\d+/g, `"due":${due}`),
    );
    await node.migrate([pinal, polk]);

    const open = (fips: string) => {
      const db = openCountyDb(node.root, fips);
      t.after(() => db.$client.close());
      return (sql: string) => db.$client.prepare(sql).all() as Json[];
    };
    const inPinal = open(pinal.fips);
    const inPolk = open(polk.fips);
    const none = async (what: string, find: () => unknown[]) => {
      for (const end = Date.now() + 100000; find().length; await wait(200))
        assert.ok(
          Date.now() < end,
          `${what}: ${JSON.stringify(find()).slice(0, 500)}`,
        );
    };
    const groups = {
      county: "County",
      tax: "Tax",
      sales_history: "Sales History",
    };
    const publish = async (key: string) =>
      (
        await node.post(`${node.ingress}/SharedPublisher/04021~${key}/run`, {})
      ).json() as Promise<SharedPublisherStatus>;
    // Published while the rest is still being made, so the second round has to
    // go on from the outputs of the previous release.
    for (const key of Object.keys(groups)) {
      const first = await publish(key);
      assert.equal(first.stage, "published", first.error);
      setPrStatus(first.pending!.pr, "merged");
    }

    const unfinished =
      "SELECT consumer_id, status FROM steps WHERE status NOT IN ('completed', 'skipped', 'rejected')";
    await none("requests", () => inPinal("SELECT record_index FROM requests"));
    // A blocked transform holds the others of its kind until somebody acts.
    await none("steps beside the blocked transform", () =>
      inPinal(unfinished + " AND transform_id <> 'sales_history'"),
    );
    const [blocked] = inPinal(
      "SELECT archive_id FROM steps WHERE status = 'blocked'",
    );
    await node.post(
      `${node.ingress}/TransformWorker/04021~parcel_detail~sales_history~${A}/reprocess`,
      reprocessReq(blocked.archive_id, "op-1", {
        owner: "testnode",
        expectedStatus: "blocked",
      }),
    );
    await none("steps", () => inPinal(unfinished));
    await none("joined steps", () => inPolk(unfinished));
    await none("joins", () =>
      inPolk(
        "SELECT job FROM datasets WHERE assembler IS NOT NULL AND job ->> 'phase' <> 'done'",
      ),
    );

    // Nothing was done twice and nothing was left out.
    const done = (parcel: string) =>
      calls
        .filter((c) => c.parcel.startsWith(parcel))
        .map((c) => `${c.parcel} ${c.what}`)
        .sort();
    assert.deepEqual(done("P"), [
      "P2 tax",
      ...["P4"].flatMap((p) =>
        ["county", "fetch", "sales_history", "tax"].map((w) => `${p} ${w}`),
      ),
      "P6 sales_history",
      "P7 sales_history",
      ...["P8", "P9"].flatMap((p) =>
        ["county", "fetch", "sales_history", "tax"].map((w) => `${p} ${w}`),
      ),
    ]);
    assert.deepEqual(done("K"), ["K1 tax", "K1 tax", "K2 tax", "K2 tax"]);
    assert.equal(calls.filter((c) => c.what === "join").length, 1);
    // The failed step kept its retry time.
    assert.ok(
      calls.find((c) => c.parcel === "P2" && c.what === "tax")!.at >= due,
    );
    assert.deepEqual(
      inPinal(
        "SELECT row ->> 'parcel_id' AS parcel FROM records ORDER BY record_index",
      ).map((r) => r.parcel),
      parcels,
    );

    /** Outputs in order: gapless, those of the previous release first. */
    const outputs = (rows: typeof inPinal, fips: string, group: string) => {
      const made = rows(
        `SELECT work_id, position, records.row FROM publications
          LEFT JOIN records ON archive_id = lineage ->> 'inputArchiveId'
          WHERE publication_group = '${group}' ORDER BY position`,
      );
      assert.deepEqual(
        made.map((o) => o.position),
        made.map((_, i) => i),
      );
      const before = fixture.state
        .filter(
          (r) =>
            r.service_key ===
              `${fips}~${group.toLowerCase().replaceAll(" ", "_")}` &&
            r.key.startsWith("pinWork:"),
        )
        .sort(
          (a, b) =>
            Number(a.key.split(":").at(-1)) - Number(b.key.split(":").at(-1)),
        )
        .map((r) => JSON.parse(r.value_utf8));
      assert.deepEqual(
        made.slice(0, before.length).map((o) => o.work_id),
        before,
      );
      return made;
    };
    const without = (parcel: string) =>
      parcels.map((p) => p.slice(0, 2)).filter((p) => p !== parcel);
    for (const [key, group, expected] of [
      ["county", "County", without("P5")],
      ["tax", "Tax", without("")],
      ["sales_history", "Sales History", without("P3")],
    ] as const) {
      const made = outputs(inPinal, pinal.fips, group);
      assert.deepEqual(
        made.map((o) => JSON.parse(o.row).parcel_id.slice(0, 2)).sort(),
        expected,
      );
      const { pending } = await publish(key);
      if (pending) setPrStatus(pending.pr, "merged");
      const last = await publish(key);
      assert.equal(last.stage, "unchanged", last.error);
      assert.equal(last.pinCursor, expected.length);
      assert.equal(last.counts.publishedSlots, expected.length);
    }
    assert.equal(outputs(inPolk, polk.fips, "County").length, 2);
    assert.equal(outputs(inPolk, polk.fips, "Tax").length, 4);
  },
);

test(
  "a switched county fetches only what neither version has",
  { skip: !restateBinary, timeout: 120000 },
  async (t) => {
    const old = await switchedNode(t);
    const node = await realNode(t, { pinal: pinalConfig("pinal.csv") });
    await cp(old.root, node.root, { recursive: true });
    const rows = (await readFile(join(old.root, run, "rows.jsonl"), "utf8"))
      .trim()
      .split("\n");
    await writeFile(
      join(node.root, "pinal.csv"),
      ["parcel_id", ...rows.map((r) => JSON.parse(r).parcel_id), ""].join("\n"),
    );
    const oldCli = elephantCli(
      fileURLToPath(new URL("fixtures/old-county-cli.mjs", import.meta.url)),
    );
    const fetched: string[] = [];
    const cli: Cli = async (args, timeout, env) => {
      if (args[1] === "fetch")
        fetched.push(await readFile(cliFlag(args, "--input"), "utf8"));
      return oldCli(args, timeout, { ...env, TROUBLE_OVER: "1" });
    };
    await node.start(
      {
        gate: openGate,
        resolve: async () => ({ cli, version: "2.11.0-local" }),
      },
      undefined,
      old.admin
        .prepare("SELECT * FROM state")
        .all() as unknown as Fixture["state"],
    );
    await node.migrate([pinal]);

    const db = openCountyDb(node.root, pinal.fips);
    t.after(() => db.$client.close());
    const all = (sql: string) =>
      db.$client
        .prepare(sql)
        .all()
        .map((row) => Object.values(row));
    const listDone = `SELECT 1 FROM sources
      WHERE config_commit = '${D}' AND progress ->> 'listDone'`;
    for (const end = Date.now() + 60000; !all(listDone).length; await wait(200))
      assert.ok(
        Date.now() < end,
        JSON.stringify([fetched, all("SELECT * FROM sources")]),
      );
    await wait(2000); // Several more passes find nothing else to do.

    assert.deepEqual(fetched.map((row) => JSON.parse(row).parcel_id).sort(), [
      "P14",
      "P15",
      "P4 fetch-fails",
    ]);
    assert.deepEqual(all("SELECT * FROM requests"), []);
    // Every parcel once, all of them under the version in use.
    assert.deepEqual(
      all(
        "SELECT config_commit, count(*), count(DISTINCT record_key) FROM records GROUP BY 1",
      ),
      [[D, 15, 15]],
    );
    // The outputs of both versions are listed first, without a gap.
    const groups = all(
      `SELECT publication_group, count(*), max(position),
        sum(config_commit = '${A}') FROM publications
        WHERE listed_under = '${D}' GROUP BY 1`,
    );
    assert.equal(groups.length, 3);
    for (const [, made, last, before] of groups) {
      assert.equal(last, Number(made) - 1);
      assert.ok(Number(before) >= 3);
    }
    assert.deepEqual(
      all(
        "SELECT count(*) FROM publications WHERE listed_under <> '" + D + "'",
      ),
      [[0]],
    );
  },
);
