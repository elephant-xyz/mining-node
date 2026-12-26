import assert from "node:assert/strict";
import { fork, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import { existsSync, readdirSync } from "node:fs";
import {
  chmod,
  lstat,
  mkdir,
  readFile,
  rename,
  rm,
  symlink,
  writeFile,
} from "node:fs/promises";
import os from "node:os";
import { dirname, join } from "node:path";
import { test, type TestContext } from "node:test";
import { setTimeout as wait } from "node:timers/promises";
import { and, eq } from "drizzle-orm";
import { createArtifactStore } from "../src/artifact-store.ts";
import { readConfig, type SharedInputCountyConfig } from "../src/config.ts";
import { switchPlan } from "../src/config-change.ts";
import type { CountyPlan } from "../src/county-plan.ts";
import { openCountyDb } from "../src/county-db.ts";
import { county, datasets, records, steps } from "../src/county-schema.ts";
import {
  datasetAssembler,
  type AssemblyJobState,
} from "../src/dataset-assembler.ts";
import { AssignmentAborted } from "../src/dataset-dispatch.ts";
import {
  ARTIFACT_STORAGE_PREFIX,
  assembledArtifactKey,
  buildConsumer,
  datasetsForSource,
  datasetTrackerKey,
  sourceArchiveKey,
  sourceConsumersFromPlan,
  sourceRecordKey,
  storedCommit,
} from "../src/input-state.ts";
import type { Cli } from "../src/mortgage-publish.ts";
import { DATASET, joinByParcel, PHASES } from "./assembler-node.ts";
import {
  cliFlag,
  COMMIT_A,
  COMMIT_B,
  createRuntimeHarness,
  drainSent,
  hillsboroughConfig,
  hillsboroughPlan,
  sha256,
  startRestate,
  tmpRoot,
  watchSyncs,
  writeFakeAssemblyOutput,
  type HarnessHooks,
  type ServiceDef,
} from "./shared-input-harness.ts";

const parcels = (count: number) =>
  Array.from(
    { length: count },
    (_, i) => `P-${String(i + 1).padStart(4, "0")}`,
  );

/** A Hillsborough county whose downloads are already in the database. */
async function setup(
  t: TestContext,
  opts: {
    cli?: Cli;
    hooks?: HarnessHooks;
    config?: Record<string, unknown>;
    migrated?: boolean;
  } = {},
) {
  const root = await tmpRoot(t, "assembler-");
  const plan = hillsboroughPlan();
  const cfg = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root },
      counties: {
        hillsborough: {
          enabled: true,
          owner: "studio",
          retryMs: 1000,
          ...hillsboroughConfig("/unused.csv", "/unused.csv"),
          ...opts.config,
        },
      },
    }),
  );
  const c = {
    ...(cfg.counties.hillsborough as SharedInputCountyConfig),
    county: "hillsborough",
  };
  const db = openCountyDb(root, plan.fips);
  t.after(() => db.$client.close());
  db.insert(county)
    .values({
      fips: plan.fips,
      state: plan.state,
      county: plan.county,
      scriptCounty: plan.scriptCounty,
      migratedAt: opts.migrated === false ? null : 1,
    })
    .run();
  const store = createArtifactStore(cfg.storage);
  const node = {
    ownedChecks: Infinity,
    // Like release 0.1.385 and before, so that few records make several steps.
    commitPages: 1 as number | undefined,
    joins: 0,
    mostPuts: 0,
    /** Thrown after a ZIP is linked, when its folder is synced. */
    syncError: undefined as Error | undefined,
  };
  const synced = <T>(value: T) => {
    if (node.syncError) throw node.syncError;
    return value;
  };
  let puts = 0;
  const artifacts: typeof store = {
    ...store,
    putAssembledArchive: async (...args) => {
      node.mostPuts = Math.max(node.mostPuts, ++puts);
      return store
        .putAssembledArchive(...args)
        .then(synced)
        .finally(() => puts--);
    },
    storedAssembledArchive: (params) =>
      store.storedAssembledArchive(params).then(synced),
  };
  const cli: Cli = async (args, timeoutMs, env) => {
    assert.deepEqual(args.slice(0, 2), ["prepare", "assemble"]);
    node.joins++;
    return opts.cli ? opts.cli(args, timeoutMs, env) : joinByParcel(args);
  };
  const assembler = datasetAssembler({
    root,
    artifacts,
    countyDb: () => db,
    verify: async () => {
      if (node.ownedChecks-- <= 0) throw Error("Assignment changed");
    },
    resolve: async () => ({ cli, version: "2.11.0-test" }),
    get commitPages() {
      return node.commitPages;
    },
    feedRecords: (ctx, msg) =>
      ctx
        .objectSendClient(
          { name: "RecordFeeder" } as unknown as typeof assembler,
          msg.plan.fips,
        )
        .run(msg as never),
  });
  const h = createRuntimeHarness(
    [assembler] as unknown as ServiceDef[],
    opts.hooks,
  );
  const key = datasetTrackerKey(plan.fips, DATASET, plan.configCommit);

  /** Stores one ZIP per row the way a finished fetch does. */
  async function deliver(
    sourceId: string,
    rows: string[],
    first = 1,
    registeredAt = first,
  ) {
    await mkdir(join(root, "staged"), { recursive: true });
    for (const [i, row] of rows.entries()) {
      const params = {
        fips: plan.fips,
        configCommit: plan.configCommit,
        sourceId,
        runId: "run-1",
        recordIndex: first + i,
      };
      const staged = join(root, "staged", "record.zip");
      await writeFile(staged, `${sourceId}:${row}`);
      const { archive } = await artifacts.putSourceArchive(params, staged);
      const { kind: _storage, ...stored } = archive;
      const archiveId = sourceArchiveKey(params);
      db.insert(records)
        .values({
          archiveId,
          kind: "source",
          ...params,
          recordKey: sourceRecordKey({ sourceId, row }),
          row,
          ...stored,
          registeredAt: registeredAt + i,
        })
        .run();
      for (const spec of sourceConsumersFromPlan(plan, sourceId))
        db.insert(steps)
          .values({
            archiveId,
            configCommit: plan.configCommit,
            ...buildConsumer(spec, 1),
          })
          .run();
    }
  }

  const { assemble, sources, transforms } = datasetsForSource(
    plan,
    "permits",
  )[0];
  db.insert(datasets)
    .values({
      datasetId: DATASET,
      configCommit: plan.configCommit,
      sources,
      transforms,
      assembler: assemble,
      completedSources: {},
    })
    .run();
  const dataset = () =>
    db.select().from(datasets).where(eq(datasets.datasetId, DATASET)).get()!;

  /** Records that a source finished its run. */
  const complete = (sourceId: string) =>
    db
      .update(datasets)
      .set({
        completedSources: { ...dataset().completedSources, [sourceId]: 1 },
      })
      .run();

  /** Both sources finish with the same parcels. */
  async function fill(count: number) {
    for (const source of ["assessor", "permits"]) {
      await deliver(source, parcels(count));
      complete(source);
    }
  }

  const runWith = (used: CountyPlan) =>
    h.invoke(
      "DatasetAssembler",
      datasetTrackerKey(used.fips, DATASET, used.configCommit),
      "run",
      { c, plan: used, datasetId: DATASET },
    );
  let current = plan;
  const run = () => runWith(current);
  /** Runs the assembler until it stops asking to continue right away. */
  const drain = () =>
    drainSent(h, (m) => m.to === "DatasetAssembler" && !m.delayMs, 500);
  return {
    root,
    plan,
    c,
    db,
    key,
    h,
    node,
    deliver,
    complete,
    run,
    runWith,
    drain,
    /** What the fleet does when the county gets another configuration. */
    async adopt(next: CountyPlan) {
      const own = openCountyDb(root, plan.fips);
      current = await switchPlan(own, next, current).finally(() =>
        own.$client.close(),
      );
    },
    /** Lets the planned wait pass, which must be this long, and goes on. */
    async retryAfter(ms: number) {
      const at = h.sent.findIndex((m) => m.delayMs);
      assert.equal(h.sent[at]?.delayMs, ms);
      h.sent.splice(at, 1);
      h.advanceClock(ms);
      await run();
      await drain();
    },
    fill,
    async start(count: number) {
      await fill(count);
      await run();
    },
    status: () =>
      h.invoke<AssemblyJobState | null>("DatasetAssembler", key, "status"),
    dataset,
    deleted: () =>
      db
        .select()
        .from(records)
        .where(eq(records.cleanupPhase, "deleted"))
        .all(),
    joined: () =>
      db.select().from(records).where(eq(records.datasetId, DATASET)).all(),
    sourceRecords: (sourceId: string) =>
      db.select().from(records).where(eq(records.sourceId, sourceId)).all(),
    stepsOf: (archiveId: string) =>
      db.select().from(steps).where(eq(steps.archiveId, archiveId)).all(),
    assembleStep: (archiveId: string) =>
      db
        .select()
        .from(steps)
        .where(and(eq(steps.archiveId, archiveId), eq(steps.kind, "assemble")))
        .get()!,
  };
}

test("a joined dataset waits for every source, then leaves one ready step per transform", async (t) => {
  const s = await setup(t);
  await s.deliver("assessor", parcels(30));
  s.complete("assessor");
  await s.run();
  await s.drain();
  assert.equal(s.node.joins, 0);
  assert.equal(await s.status(), null);

  await s.deliver("permits", parcels(30));
  s.complete("permits");
  await s.run();
  await s.drain();

  assert.equal(s.node.joins, 1);
  const joined = s.joined();
  assert.deepEqual(
    joined.map((r) => r.recordKey),
    parcels(30),
  );
  for (const record of joined) {
    assert.equal(record.runId, "asm-1");
    assert.equal(
      sha256(await readFile(join(s.root, record.location))),
      sha256(`joined:${record.recordKey}:2`),
    );
    assert.deepEqual(
      s
        .stepsOf(record.archiveId)
        .map(({ consumerId, publicationGroup, status }) => [
          consumerId,
          publicationGroup,
          status,
        ]),
      [
        ["transform:parcel_enriched:enriched_sales", "Sales History", "ready"],
        ["transform:parcel_enriched:enriched_tax", "Tax", "ready"],
      ],
    );
  }
  const feeds = s.h.sent.filter((m) => m.to === "RecordFeeder");
  assert.equal(feeds.length, 2, "one wake-up per stored page");
  assert.deepEqual(feeds[0], {
    to: "RecordFeeder",
    key: "12057",
    method: "run",
    input: { c: s.c, plan: s.plan },
  });

  for (const source of ["assessor", "permits"])
    for (const { archiveId } of s.sourceRecords(source))
      assert.equal(s.assembleStep(archiveId).status, "completed");
  const { status, attempts, snapshotCounts } = s.dataset();
  assert.deepEqual(
    { status, attempts, snapshotCounts },
    {
      status: "completed",
      attempts: 1,
      snapshotCounts: { assessor: 30, permits: 30 },
    },
  );
  const job = await s.status();
  assert.equal(job?.phase, "done");
  assert.equal(job?.declaredCount, 30);
  assert.equal(job?.committedRecords, 30);
  assert.equal(
    existsSync(
      join(s.root, "assembly-work", "12057", COMMIT_A, DATASET, "asm-1"),
    ),
    false,
  );
});

const zipOf = (s: { root: string }, record: { location: string }) =>
  existsSync(join(s.root, record.location));

test("a source ZIP is deleted after the join only when no other dataset still reads it", async (t) => {
  const s = await setup(t);
  await s.fill(3);
  // The pass-through dataset has finished with the first two parcels.
  const [first, second, third] = s.sourceRecords("assessor");
  for (const [record, status] of [
    [first, "completed"],
    [second, "skipped"],
  ] as const)
    s.db
      .update(steps)
      .set({ status })
      .where(
        and(eq(steps.archiveId, record.archiveId), eq(steps.kind, "transform")),
      )
      .run();

  await s.run();
  await s.drain();

  assert.equal((await s.status())?.phase, "done");
  assert.deepEqual(
    [first, second, third].map((r) => zipOf(s, r)),
    [false, false, true],
  );
  assert.ok(s.sourceRecords("permits").every((r) => !zipOf(s, r)));
  assert.equal(s.deleted().length, 5);
  assert.equal(s.assembleStep(third.archiveId).status, "completed");
});

test("a page is on disk before Restate learns of it, and before its inputs are deleted", async (t) => {
  const work = () => ({
    joined: s.joined().length,
    acknowledged: s.db
      .$count(
        steps,
        and(eq(steps.kind, "assemble"), eq(steps.status, "completed")),
      )
      .sync(),
    zips: s.sourceRecords("permits").filter((r) => zipOf(s, r)).length,
  });
  const synced: ReturnType<typeof work>[] = [];
  const s = await setup(t, {
    hooks: {
      // After a power cut Restate goes on from here, whatever SQLite has lost.
      afterRun: (_service, _key, name) => {
        if (name !== "commit-page" && name !== "acknowledge-page") return;
        assert.deepEqual(s.dataset(), row, name);
      },
    },
  });
  let row = s.dataset();
  watchSyncs(t, () => {
    synced.push(work());
    row = s.dataset();
  });

  await s.start(30);
  await s.drain();

  assert.deepEqual(synced, [
    { joined: 25, acknowledged: 0, zips: 30 },
    { joined: 30, acknowledged: 0, zips: 30 },
    // Another dataset still reads the assessor's ZIPs.
    { joined: 30, acknowledged: 25, zips: 30 },
    { joined: 30, acknowledged: 30, zips: 30 },
    { joined: 30, acknowledged: 55, zips: 30 },
    { joined: 30, acknowledged: 60, zips: 5 },
  ]);
  assert.equal(work().zips, 0);

  // A power cut now takes the job back to the last sync. The scratch files are
  // gone, so there must be no page left to read.
  assert.equal((await s.status())?.phase, "done");
  s.db.update(datasets).set(row).run();
  await s.run();
  await s.drain();
  assert.equal((await s.status())?.phase, "done");
});

/** Stops the assembler after its first stored page and rewinds its job. */
async function storeFirstPageTwice(t: TestContext) {
  let crashed = false;
  const s = await setup(t, {
    hooks: {
      afterRun: (_service, _key, name) => {
        if (name !== "commit-page" || crashed) return;
        crashed = true;
        throw Error("crash after the page was stored");
      },
    },
  });
  await s.start(30);
  await assert.rejects(() => s.drain(), /crash after the page/);
  assert.equal(s.joined().length, 25);
  // Restate repeats the step with the job it had read before the crash. The
  // migration can bring the same state: records stored, job not advanced yet.
  const { job } = s.dataset();
  s.db
    .update(datasets)
    .set({ job: { ...job!, commitOffset: 0, committedRecords: 0 } })
    .run();
  return s;
}

test("repeating a stored page adds nothing twice and does not bring back a deleted ZIP", async (t) => {
  const s = await storeFirstPageTwice(t);
  const [used] = s.joined();
  s.db
    .update(steps)
    .set({ status: "completed" })
    .where(eq(steps.archiveId, used.archiveId))
    .run();
  await rm(join(s.root, used.location));

  await s.run();
  await s.drain();

  assert.equal(s.joined().length, 30);
  assert.equal(zipOf(s, used), false);
  assert.ok(s.stepsOf(used.archiveId).every((x) => x.status === "completed"));
  const job = await s.status();
  assert.equal(job?.phase, "done");
  assert.equal(job?.committedRecords, 30);
  assert.equal(s.node.joins, 1);
  assert.equal(
    s.h.sent.filter((m) => m.to === "RecordFeeder").length,
    2,
    "the wake-up lost in the crash is sent again",
  );
});

test("losing the scratch files after a first stored page rebuilds the same run", async (t) => {
  const s = await storeFirstPageTwice(t);
  await rm(join(s.root, "assembly-work"), { recursive: true });

  await s.run();
  await s.drain();
  await s.retryAfter(1000);
  await s.retryAfter(1000);

  assert.equal((await s.status())?.phase, "done");
  assert.equal(s.dataset().attempts, 1);
  assert.equal(s.node.joins, 2);
  const joined = s.joined();
  assert.equal(joined.length, 30, "no parcel is joined twice");
  assert.deepEqual([...new Set(joined.map((r) => r.runId))], ["asm-1"]);
});

/** Runs `fn` before the given attempt to store a page of joined records. */
function beforeCommit(at: number, fn: () => Promise<unknown>): HarnessHooks {
  let attempt = 0;
  return {
    beforeRun: async (_service, _key, name) => {
      if (name === "commit-page" && ++attempt === at) await fn();
    },
  };
}

test("a bad assembler answer releases no source, and each retry starts from a clean run", async (t) => {
  const faults: [string, (args: string[], report: Report) => unknown][] = [
    ["wrong commit", (_a, r) => (r.report.config_commit = "b".repeat(40))],
    ["wrong count", (_a, r) => r.report.count++],
    ["key is not text", (a) => editIndex(a, (x) => ({ ...x, record_key: 5 }))],
    [
      "path outside the output",
      (a) => editIndex(a, (x) => ({ ...x, archive: "records/../../x.zip" })),
    ],
    [
      "archive is a link",
      async (a) => {
        const { archive } = (await readIndex(a))[0];
        const file = join(cliFlag(a, "--output"), archive);
        const outside = join(cliFlag(a, "--output"), "outside.zip");
        await writeFile(outside, await readFile(file));
        await rm(file);
        await symlink(outside, file);
      },
    ],
    [
      "archive has another digest",
      (a) => editIndex(a, (x) => ({ ...x, archive_sha256: "0".repeat(64) })),
    ],
    [
      "source is not part of the join",
      (a) =>
        editIndex(a, (x) => ({
          ...x,
          sources: [{ ...x.sources[0], source_id: "other" }],
        })),
    ],
  ];
  const runDirs: string[] = [];
  const s = await setup(t, {
    cli: async (args) => {
      const report = await joinByParcel(args);
      const fault = faults[runDirs.length];
      runDirs.push(join(cliFlag(args, "--output"), ".."));
      await fault?.[1](args, report);
      return report;
    },
  });
  await s.start(1);
  await s.drain();
  for (const [i, [name]] of faults.entries()) {
    const row = s.dataset();
    assert.equal(row.status, "failed", name);
    assert.ok(row.lastError, name);
    assert.equal(row.attempts, i + 1);
    assert.equal(s.joined().length, 0, name);
    assert.deepEqual(s.deleted(), [], name);
    assert.equal(existsSync(runDirs[i]), false, name);
    await s.retryAfter(1000 * 2 ** i);
  }
  assert.equal(new Set(runDirs).size, faults.length + 1);
  assert.equal(s.dataset().status, "completed");
  assert.equal(s.dataset().lastError, null);
  assert.equal(s.joined().length, 1);
  assert.equal(s.joined()[0].runId, "asm-8");
});

type Report = Awaited<ReturnType<typeof joinByParcel>>;
type IndexLine = {
  record_key: unknown;
  archive: string;
  archive_sha256: string;
  sources: { source_id: string }[];
};
const indexPath = (args: string[]) =>
  join(cliFlag(args, "--output"), "index.jsonl");
const readIndex = async (args: string[]) =>
  (await readFile(indexPath(args), "utf8"))
    .trimEnd()
    .split("\n")
    .map((line) => JSON.parse(line) as IndexLine);
async function editIndex(args: string[], edit: (line: IndexLine) => IndexLine) {
  const lines = (await readIndex(args)).map((x) => JSON.stringify(edit(x)));
  await writeFile(indexPath(args), lines.join("\n") + "\n");
}

test("nothing moves while another node owns the county", async (t) => {
  const s = await setup(t);
  await s.start(1);
  const phases = new Set<string | undefined>();
  for (;;) {
    const before = s.dataset();
    phases.add(before.job?.phase);
    if (before.job?.phase === "done") break;
    s.node.ownedChecks = 0;
    await s.run();
    assert.deepEqual(s.dataset(), before);
    s.node.ownedChecks = Infinity;
    await s.run();
  }
  assert.deepEqual([...phases], ["stage", "assemble", "commit", "ack", "done"]);
});

test("a finished join is used after a restart, and a damaged or unfinished one is made again", async (t) => {
  type Damage = (args: string[]) => Promise<unknown>;
  const cases: [string, number, Damage | undefined][] = [
    [
      "finished, and Finder looked at it",
      1,
      (a) =>
        writeFile(join(cliFlag(a, "--output"), "records", ".DS_Store"), "x"),
    ],
    [
      "without one of its ZIPs",
      2,
      async (a) =>
        rm(join(cliFlag(a, "--output"), (await readIndex(a))[1].archive)),
    ],
    [
      "index cut between two lines",
      2,
      async (a) => {
        const [first] = await readIndex(a);
        await writeFile(indexPath(a), JSON.stringify(first) + "\n");
      },
    ],
    [
      "nothing left in it",
      2,
      async (a) => {
        await rm(cliFlag(a, "--output"), { recursive: true });
        await writeFakeAssemblyOutput(cliFlag(a, "--output"), []);
      },
    ],
    [
      "the machine was started since",
      2,
      // Below zero: the files are only milliseconds old.
      async () => t.mock.method(os, "uptime", () => -60),
    ],
    [
      "the CLI was stopped",
      2,
      async (a) => {
        const out = cliFlag(a, "--output");
        await rename(out, join(out, "..", ".assemble-x1Y2z3"));
      },
    ],
  ];
  for (const [name, joins, damage] of cases) {
    let args: string[] = [];
    let found: string[] = [];
    const s: Setup = await setup(t, {
      cli: async (a) => {
        found = readdirSync(join(cliFlag(a, "--output"), ".."));
        const report = await joinByParcel(a);
        // The node stops before it can save the first answer.
        const first = !args.length;
        args = a;
        if (first) throw new AssignmentAborted("stopped");
        return report;
      },
    });
    await s.start(3);
    await s.drain();
    assert.equal(s.dataset().job?.phase, "assemble", name);
    await damage?.(args);

    await s.run();
    await s.drain();
    t.mock.restoreAll();
    assert.equal(s.dataset().status, "completed", name);
    assert.equal(s.dataset().attempts, 1, name);
    assert.equal(s.joined().length, 3, name);
    assert.equal(s.node.joins, joins, name);
    assert.deepEqual(
      found.filter((f) => f === "output" || f.startsWith(".")),
      [],
      name,
    );
  }
});

test("one step stores 250 records, a few at a time, and the release before goes on from there", async (t) => {
  let commits = 0;
  const s = await setup(t, {
    hooks: {
      beforeRun: (_service, _key, name) => {
        // The node stops when some of the first ZIPs are moved.
        if (name === "commit-page" && ++commits === 1) s.node.ownedChecks = 90;
      },
    },
  });
  s.node.commitPages = undefined;
  await s.start(530);
  await s.drain();
  assert.equal(commits, 1);
  assert.equal(s.joined().length, 0);

  s.node.ownedChecks = Infinity;
  await s.run();
  assert.equal(commits, 2);
  assert.equal(s.joined().length, 250);
  assert.equal(s.dataset().job?.committedRecords, 250);
  assert.equal(s.node.mostPuts, 32);

  s.node.commitPages = 1;
  await s.run();
  assert.equal(s.joined().length, 275);

  s.node.commitPages = undefined;
  await s.drain();
  assert.equal(commits, 5); // 250, 25, 250 and 5
  assert.equal(s.dataset().status, "completed");
  assert.equal(s.dataset().attempts, 1);
  assert.deepEqual(
    s.joined().map((r) => r.recordKey),
    parcels(530),
  );
  assert.ok(s.joined().every((r) => zipOf(s, r)));
});

test("a damaged ZIP does not keep the pages before it from being stored", async (t) => {
  let args: string[] = [];
  const s = await setup(t, {
    cli: async (a) => {
      const report = await joinByParcel(a);
      if (!args.length) {
        const { archive } = (await readIndex(a))[60];
        await writeFile(join(cliFlag(a, "--output"), archive), "damaged");
      }
      args = a;
      return report;
    },
  });
  s.node.commitPages = undefined;
  await s.start(100);
  await s.drain();
  assert.equal(s.joined().length, 0);
  await s.retryAfter(1000);
  assert.equal(s.joined().length, 25);
  await s.retryAfter(1000);
  assert.equal(s.joined().length, 50);
  await s.retryAfter(1000);
  assert.equal(s.node.joins, 1);
  await s.retryAfter(1000);
  assert.equal(s.node.joins, 2);
  assert.equal(s.dataset().status, "completed");
  assert.deepEqual(
    s
      .joined()
      .map((r) => r.recordKey)
      .sort(),
    parcels(100),
  );
});

test("losing ownership while joined records are stored leaves none of them", async (t) => {
  const s = await setup(t, {
    hooks: {
      // The first check of the step passes; then the first ZIP is refused, or
      // both ZIPs are stored and only the records are refused.
      beforeRun: (_service, _key, name) => {
        if (name === "commit-page") s.node.ownedChecks = allowed.shift()!;
      },
    },
  });
  const allowed = [1, 3, Infinity];
  const zips = join(
    s.root,
    `${ARTIFACT_STORAGE_PREFIX}12057/${COMMIT_A}/datasets/${DATASET}`,
  );
  await s.start(2);
  await s.drain();
  assert.equal(existsSync(zips), false);

  s.node.ownedChecks = Infinity;
  await s.run();
  assert.equal(existsSync(zips), true);
  assert.equal(s.joined().length, 0);
  assert.equal(s.dataset().job?.phase, "commit");

  s.node.ownedChecks = Infinity;
  await s.run();
  await s.drain();
  assert.equal(s.joined().length, 2);
  assert.equal(s.dataset().attempts, 1);
});

test("stored ZIPs whose folder cannot be synced wait for the disk and are not joined again", async (t) => {
  const s = await setup(t);
  s.node.syncError = Object.assign(Error("fsync failed"), {
    errorKind: "dependency_unavailable",
  });
  await s.start(1);
  await s.drain();
  await s.retryAfter(1000);
  await s.retryAfter(2000);
  await s.retryAfter(4000);
  assert.match(
    s.dataset().lastError ?? s.dataset().job?.lastError ?? "",
    /fsync/,
  );
  assert.equal(s.joined().length, 0);
  s.node.syncError = undefined;
  await s.retryAfter(8000);
  assert.equal((await s.status())?.phase, "done");
  assert.equal(s.joined().length, 1);
  assert.equal(s.node.joins, 1);
});

test("stored ZIPs that can never be read are joined again", async (t) => {
  const s = await setup(t);
  s.node.syncError = Error("EACCES");
  await s.start(1);
  await s.drain();
  await s.retryAfter(1000);
  await s.retryAfter(2000);
  await s.retryAfter(1000); // the rebuild
  assert.equal(s.node.joins, 2);
});

test("lost scratch files are rebuilt under the same run, waiting longer after a failed rebuild", async (t) => {
  const runDirs: string[] = [];
  const s = await setup(t, {
    cli: async (args) => {
      runDirs.push(join(cliFlag(args, "--output"), ".."));
      if (runDirs.length === 2)
        return {
          ok: false,
          report: {
            command: "prepare",
            input: "x".repeat(300),
            error: "crash",
          },
        };
      return joinByParcel(args);
    },
    hooks: beforeCommit(2, () => rm(runDirs[0], { recursive: true })),
  });
  await s.start(27);
  await s.drain();
  const firstPage = s.joined();
  assert.equal(firstPage.length, 25);

  await s.retryAfter(1000); // still missing: rebuild
  await s.retryAfter(1000); // the rebuild fails
  assert.equal(runDirs.length, 2);
  assert.match((await s.status())?.lastError ?? "", /crash/);
  assert.equal(s.dataset().status, "running");
  assert.deepEqual(s.deleted(), []);
  await s.retryAfter(2000);

  assert.equal(new Set(runDirs).size, 1);
  assert.equal(runDirs.length, 3);
  assert.equal(s.dataset().status, "completed");
  assert.equal(s.dataset().attempts, 1);
  assert.deepEqual(s.joined().slice(0, 25), firstPage);
  assert.equal(s.joined().length, 27);
  assert.equal(existsSync(runDirs[0]), false);
});

test("a rebuild with another result stops for good instead of mixing two results", async (t) => {
  let runDir = "";
  const s = await setup(t, {
    cli: async (args) => {
      const report = await joinByParcel(args);
      if (runDir)
        await editIndex(args, (x) => ({
          ...x,
          sources: x.sources.toReversed(),
        }));
      runDir = join(cliFlag(args, "--output"), "..");
      return report;
    },
    hooks: beforeCommit(2, () => rm(runDir, { recursive: true })),
  });
  await s.start(27);
  await s.drain();
  await s.retryAfter(1000);
  await s.retryAfter(1000);

  assert.equal((await s.status())?.phase, "failed");
  assert.equal(s.dataset().status, "failed");
  assert.match(s.dataset().lastError ?? "", /diverged/);
  assert.equal(s.joined().length, 25);
  assert.deepEqual(s.deleted(), []);
  assert.equal(existsSync(runDir), false);

  s.h.advanceClock(86400000);
  await s.run();
  assert.equal(s.node.joins, 2);
  assert.equal(s.dataset().attempts, 1);
});

test("a failed write is only tried again, but a damaged index is rebuilt", async (t) => {
  let index = "";
  let storeDir = "";
  let attempt = 0;
  const s = await setup(t, {
    cli: (args) => {
      index = indexPath(args);
      return joinByParcel(args);
    },
    hooks: {
      beforeRun: async (_service, _key, name) => {
        if (name !== "commit-page") return;
        attempt++;
        if (attempt === 2) {
          storeDir = dirname(join(s.root, s.joined()[0].location));
          await chmod(storeDir, 0o555);
        }
        if (attempt === 3) {
          await chmod(storeDir, 0o755);
          // Only the key changes: file size and ZIP digests still match.
          const text = await readFile(index, "utf8");
          await writeFile(index, text.replace("P-0026", "P-9926"));
        }
      },
    },
  });
  await s.start(27);
  await s.drain();
  assert.equal(s.joined().length, 25);
  await s.retryAfter(1000);
  assert.equal(s.node.joins, 1);
  assert.equal(s.joined().length, 25);
  await s.retryAfter(2000);
  assert.match((await s.status())?.lastError ?? "", /digest mismatch/i);
  await s.retryAfter(1000);
  assert.equal(s.node.joins, 2);
  assert.deepEqual(
    s.joined().map((r) => r.recordKey),
    parcels(27),
  );
});

test("the assembler gets its own parameters and time limit, and an empty result is a finished one", async (t) => {
  const calls: unknown[] = [];
  const empty: Cli = async (args, timeoutMs) => {
    calls.push({
      params: args.includes("--params")
        ? JSON.parse(await readFile(cliFlag(args, "--params"), "utf8"))
        : undefined,
      cli: Number(cliFlag(args, "--timeout-ms")),
      outer: timeoutMs,
    });
    const report = await joinByParcel(args);
    await rm(cliFlag(args, "--output"), { recursive: true });
    await writeFakeAssemblyOutput(cliFlag(args, "--output"), []);
    report.report.count = 0;
    return report;
  };
  for (const assembly of [
    { [DATASET]: { params: { tax_year: 2026 }, timeoutMs: 3600000 } },
    undefined,
  ]) {
    const s = await setup(t, {
      cli: empty,
      config: {
        params: { url: "https://example.org/roll.zip" },
        publish: { enabled: false, timeoutMs: 60000 },
        assembly,
      },
    });
    await s.start(1);
    await s.drain();
    assert.equal((await s.status())?.phase, "done");
    assert.equal(s.joined().length, 0);
    assert.equal(s.h.sent.length, 0);
    assert.equal(
      s.assembleStep(s.sourceRecords("permits")[0].archiveId).status,
      "completed",
    );
  }
  assert.deepEqual(calls, [
    { params: { tax_year: 2026 }, cli: 3600000, outer: 3660000 },
    { params: undefined, cli: 1800000, outer: 1860000 },
  ]);
});

test("records that arrive after the join started stay for later, wherever they sort", async (t) => {
  const s = await setup(t);
  await s.start(30);
  await s.deliver("permits", ["P-9999"], 31);
  // A clock that was set back can place a later record first.
  while (s.dataset().job?.sourceOffset !== 25 || !s.dataset().job?.sourceIdx)
    await s.run();
  await s.deliver("permits", ["P-9998"], 32, 0);
  while (s.dataset().job?.phase !== "ack") await s.run();
  await s.deliver("permits", ["P-9997"], 33, -1);
  await s.run();
  await s.drain();

  assert.equal((await s.status())?.phase, "done");
  assert.equal(s.joined().length, 30);
  const joined = new Set(s.joined().map((r) => r.recordKey));
  for (const record of s.sourceRecords("permits")) {
    const used = joined.has(record.row!);
    assert.equal(
      s.assembleStep(record.archiveId).status,
      used ? "completed" : "pending",
      record.row!,
    );
    assert.equal(zipOf(s, record), !used, record.row!);
  }
  assert.equal(s.deleted().length, 30);
});

test("a page staged in another order by the previous release does not leave a record out", async (t) => {
  const s = await setup(t);
  await s.start(30);
  const runDir = `assembly-work/12057/${COMMIT_A}/${DATASET}/asm-1`;
  const page = join(s.root, runDir, "manifest-pages", "0000-000000000.json");
  const entries = JSON.parse(await readFile(page, "utf8")) as unknown[];
  entries.push(...entries.splice(-2).reverse());
  await writeFile(page, JSON.stringify(entries));

  await s.drain();
  assert.match(s.dataset().lastError ?? "", /staged twice/);
  assert.equal(s.joined().length, 0);
  await s.retryAfter(1000);
  assert.equal((await s.status())?.phase, "done");
  for (const source of ["assessor", "permits"])
    for (const { archiveId } of s.sourceRecords(source))
      assert.equal(s.assembleStep(archiveId).status, "completed");
});

test("a joined source ZIP that cannot be deleted yet is left to RecordFeeder", async (t) => {
  for (const problem of ["county lost", "damaged ZIP"]) {
    const s = await setup(t);
    await s.start(1);
    // The first source stays for its other reader; the second can go.
    while (s.dataset().job?.ackSourceIdx !== 1) await s.run();
    const [zip] = s.sourceRecords("permits");
    if (problem === "damaged ZIP")
      await writeFile(join(s.root, zip.location), "damaged");
    // Starting the run and the step are allowed, deleting is not.
    else s.node.ownedChecks = 2;
    await s.run();

    const [after] = s.sourceRecords("permits");
    assert.equal(after.cleanupPhase, "deleting", problem);
    assert.equal(s.assembleStep(zip.archiveId).status, "completed");
    assert.equal(zipOf(s, zip), true);
    assert.equal(s.dataset().job?.ackSourceIdx, 2);
  }
});

test("losing the scratch files before acknowledging keeps every source ZIP", async (t) => {
  const s = await setup(t);
  await s.start(1);
  while (s.dataset().job?.phase !== "ack") await s.run();
  const runDir = `assembly-work/12057/${COMMIT_A}/${DATASET}/asm-1`;
  const pages = join(s.root, runDir, "manifest-pages");
  await rename(pages, pages + ".gone");
  await s.run();
  assert.match((await s.status())?.lastError ?? "", /ENOENT/);
  assert.equal(s.dataset().job?.phase, "ack");
  assert.deepEqual(s.deleted(), []);

  await rename(pages + ".gone", pages);
  s.h.sent.length = 0;
  s.h.advanceClock(1000);
  await s.run();
  const { lastError, blockedUntil, commitRetries } = s.dataset().job!;
  assert.deepEqual(
    { lastError, blockedUntil, commitRetries },
    { lastError: undefined, blockedUntil: undefined, commitRetries: undefined },
  );
  await s.drain();
  assert.equal((await s.status())?.phase, "done");
  assert.equal(s.deleted().length, 1);
});

test("before the county is migrated a queued call does nothing and the old job stays readable", async (t) => {
  const s = await setup(t, { migrated: false });
  const old = { phase: "commit", attempts: 3 };
  await s.start(1);
  s.h.stores.get("DatasetAssembler::" + s.key)!.set("job", old);
  assert.equal(s.dataset().status, null);
  assert.equal(s.h.sent.length, 0);
  assert.deepEqual(await s.status(), old);
});

test("a job the previous release left between two writes continues correctly", async (t) => {
  // Marked as running with its snapshot, but the job was not saved yet.
  const started = await setup(t);
  await started.start(2);
  started.db.update(datasets).set({ job: null, attempts: 4 }).run();
  await started.deliver("permits", ["P-9999"], 3);
  await started.run();
  await started.drain();
  assert.equal(started.dataset().attempts, 4);
  assert.deepEqual(started.dataset().snapshotCounts, {
    assessor: 2,
    permits: 2,
  });
  assert.equal(started.joined()[0].runId, "asm-4");

  // Marked as failed, but the job still says it is staging.
  const failed = await setup(t);
  await failed.start(2);
  failed.db.update(datasets).set({ status: "failed", attempts: 1 }).run();
  await failed.run();
  await failed.drain();
  assert.equal(failed.joined()[0].runId, "asm-2");
  assert.equal(failed.joined().length, 2);

  // All records stored and marked as completed, but the job still commits.
  const stored = await setup(t);
  await stored.start(2);
  while (stored.dataset().job?.phase !== "commit") await stored.run();
  const { job } = stored.dataset();
  await stored.run();
  stored.db.update(datasets).set({ job }).run();
  stored.h.sent.length = 0;
  await stored.run();
  await stored.drain();
  assert.equal((await stored.status())?.phase, "done");
  assert.equal(stored.joined().length, 2);
  assert.equal(stored.node.joins, 1);
});

/** The next configuration: another join script and one more transform. */
const changedPlan = (sources = ["assessor", "permits"]): CountyPlan => {
  const plan = hillsboroughPlan(COMMIT_B);
  const [group] = Object.keys(plan.publications);
  return {
    ...plan,
    sources: Object.fromEntries(
      sources.map((id) => [
        id,
        plan.sources[id] ?? { mode: "direct", host: "new.example.org" },
      ]),
    ),
    datasets: {
      ...plan.datasets,
      [DATASET]: { sources, assemble: "by_parcel_v2" },
    },
    transforms: { ...plan.transforms, enriched_new: { dataset: DATASET } },
    publications: {
      ...plan.publications,
      [group]: [...plan.publications[group], "enriched_new"],
    },
  };
};

/** The join script of each version. The new one writes other files. */
const joinWith =
  (newAssembler?: string): Cli =>
  async (args) => {
    const inputs = await readFile(cliFlag(args, "--inputs"), "utf8");
    if (JSON.parse(inputs).config_commit === COMMIT_A)
      return joinByParcel(args);
    const report = await joinByParcel(args, newAssembler);
    await editIndex(args, (line) => ({
      ...line,
      sources: line.sources.toReversed(),
    }));
    return report;
  };
const joinOfVersion = joinWith("by_parcel_v2");
const joinOfScripts = joinWith();

type Setup = Awaited<ReturnType<typeof setup>>;

/** One record per parcel, all steps there, every source read, no files left. */
function assertJoinedOnce(s: Setup, count: number) {
  assert.equal(s.dataset().configCommit, COMMIT_B);
  assert.equal(s.dataset().status, "completed");
  assert.equal(s.dataset().job?.phase, "done");
  const joined = s.joined();
  assert.deepEqual(joined.map((r) => r.recordKey).sort(), parcels(count));
  for (const record of joined) {
    assert.equal(record.configCommit, COMMIT_B);
    assert.ok(zipOf(s, record));
    assert.deepEqual(
      s
        .stepsOf(record.archiveId)
        .map((x) => [x.transformId, x.configCommit, x.status])
        .sort(),
      [
        ["enriched_new", COMMIT_B, "ready"],
        ["enriched_sales", COMMIT_B, "ready"],
        ["enriched_tax", COMMIT_B, "ready"],
      ],
    );
  }
  for (const source of ["assessor", "permits"])
    for (const { archiveId } of s.sourceRecords(source))
      assert.equal(s.assembleStep(archiveId).status, "completed");
  assert.equal(s.deleted().length, count, "the permits, once each");
  const work = join(s.root, "assembly-work", "12057");
  for (const commit of [COMMIT_A, COMMIT_B])
    assert.deepEqual(
      existsSync(join(work, commit, DATASET))
        ? readdirSync(join(work, commit, DATASET))
        : [],
      [],
    );
}

/** Where a change finds the join, and whose files are stored after it. */
const CHANGED_DURING = [
  ["stage", (job) => job.sourceOffset === 25, COMMIT_B],
  ["assemble", () => true, COMMIT_B],
  ["commit", (job) => job.committedRecords === 25, COMMIT_A],
  ["ack", (job) => job.ackOffset === 25, COMMIT_A],
] as [string, (job: AssemblyJobState) => boolean, string][];
for (const [phase, half, madeBy] of CHANGED_DURING)
  test(`a configuration change during ${phase} still joins every parcel once`, async (t) => {
    const s = await setup(t, { cli: joinOfVersion });
    await s.start(60);
    const reached = () => {
      const { job } = s.dataset();
      return job?.phase === phase && half(job);
    };
    while (!reached()) await s.run();
    const stored = s.joined().map(({ archiveId }) => archiveId);
    s.h.sent.length = 0;

    await s.adopt(changedPlan());
    // A call that was still queued with the old plan.
    const before = [s.dataset(), s.joined()];
    await s.runWith(s.plan);
    assert.deepEqual([s.dataset(), s.joined()], before);
    assert.equal(s.h.sent.length, 0);

    await s.run();
    await s.drain();
    assertJoinedOnce(s, 60);
    assert.equal(s.node.joins, 1);
    assert.deepEqual(
      s
        .joined()
        .slice(0, stored.length)
        .map(({ archiveId }) => archiveId),
      stored,
    );
    // Which version made a record can still be told from its file.
    for (const { location } of s.joined())
      assert.equal(storedCommit(location), madeBy);
  });

test("a changed join that lost its files is made again, except for the parcels it stored", async (t) => {
  const s = await setup(t, { cli: joinOfVersion });
  await s.start(60);
  while (s.dataset().job?.committedRecords !== 25) await s.run();
  s.h.sent.length = 0;
  await s.adopt(changedPlan());
  await rm(join(s.root, "assembly-work"), { recursive: true });

  await s.run();
  await s.drain();
  await s.retryAfter(1000); // still missing
  await s.retryAfter(1000); // the new version joins
  assertJoinedOnce(s, 60);
  assert.equal(s.node.joins, 2);
  const madeBy = s.joined().map(({ location }) => storedCommit(location));
  assert.equal(madeBy.filter((commit) => commit === COMMIT_A).length, 25);
});

test("a join that stopped for good goes on after a configuration change", async (t) => {
  let damage = true;
  const s = await setup(t, {
    cli: async (args) => {
      const report = await joinOfVersion(args);
      if (damage && s.node.joins === 2)
        await editIndex(args, (x) => ({
          ...x,
          sources: x.sources.toReversed(),
        }));
      return report;
    },
    hooks: beforeCommit(2, () =>
      rm(join(s.root, "assembly-work"), { recursive: true }),
    ),
  });
  await s.start(60);
  await s.drain();
  await s.retryAfter(1000);
  await s.retryAfter(1000);
  assert.equal(s.dataset().status, "failed");
  damage = false;

  await s.adopt(changedPlan());
  await s.run();
  await s.drain();
  assertJoinedOnce(s, 60);
});

/** The next version changes nothing but the join script. */
const newScripts = hillsboroughPlan(COMMIT_B);
function assertGoneOn(s: Setup, count: number, joins: number) {
  const { status, configCommit, job } = s.dataset();
  assert.deepEqual(
    [status, configCommit, job?.phase],
    ["completed", COMMIT_A, "done"],
  );
  assert.deepEqual(
    s
      .joined()
      .map((r) => r.recordKey)
      .sort(),
    parcels(count),
  );
  for (const record of s.joined()) assert.ok(zipOf(s, record));
  assert.equal(s.deleted().length, count, "the permits, once each");
  assert.equal(s.node.joins, joins);
}

for (const [phase, half, madeBy] of CHANGED_DURING)
  test(`new scripts during ${phase} do not start the join again`, async (t) => {
    const s = await setup(t, { cli: joinOfScripts });
    await s.adopt(s.plan);
    await s.start(60);
    const reached = () => {
      const { job } = s.dataset();
      return job?.phase === phase && half(job);
    };
    while (!reached()) await s.run();
    s.h.sent.length = 0;
    const before = [s.dataset(), s.joined()];

    await s.adopt(newScripts);
    // A call that was still queued with the old scripts.
    await s.runWith(s.plan);
    assert.deepEqual([s.dataset(), s.joined()], before);

    await s.run();
    await s.drain();
    assertGoneOn(s, 60, 1);
    assert.equal(s.dataset().attempts, 1);
    assert.equal(s.dataset().job?.madeBy, madeBy);
  });

test("a join that ends after the scripts changed is stored", async (t) => {
  const s: Setup = await setup(t, {
    cli: async (args) => {
      await s.adopt(newScripts);
      return joinOfScripts(args);
    },
  });
  await s.adopt(s.plan);
  await s.start(60);
  await s.drain();
  assert.equal(s.dataset().job?.phase, "commit");
  await s.run();
  await s.drain();
  assertGoneOn(s, 60, 1);
});

test("new scripts join again what lost its files, except for the parcels stored", async (t) => {
  const s = await setup(t, { cli: joinOfScripts });
  await s.adopt(s.plan);
  await s.start(60);
  while (s.dataset().job?.committedRecords !== 25) await s.run();
  const stored = s.joined();
  s.h.sent.length = 0;
  await s.adopt(newScripts);
  await rm(join(s.root, "assembly-work"), { recursive: true });

  await s.run();
  await s.drain();
  await s.retryAfter(1000); // still missing
  await s.retryAfter(1000); // the new scripts join
  assertGoneOn(s, 60, 2);
  assert.deepEqual(s.joined().slice(0, 25), stored);
});

test("a rebuild of old scripts that ends differently after the change does not stop the join", async (t) => {
  const s: Setup = await setup(t, {
    cli: async (args) => {
      const report = await joinByParcel(args);
      if (s.node.joins === 2) {
        await s.adopt(newScripts);
        await editIndex(args, (line) => ({
          ...line,
          sources: line.sources.toReversed(),
        }));
      }
      return report;
    },
    hooks: beforeCommit(2, () =>
      rm(join(s.root, "assembly-work"), { recursive: true }),
    ),
  });
  await s.adopt(s.plan);
  await s.start(60);
  while (s.node.joins < 2) {
    s.h.advanceClock(1000);
    await s.run();
  }
  assert.notEqual(s.dataset().job?.phase, "failed");
  s.h.sent.length = 0;
  s.h.advanceClock(1000);
  await s.run();
  await s.drain();
  assertGoneOn(s, 60, 3);
});

test("a rebuild that new scripts take over is made again as a new run", async (t) => {
  const s = await setup(t, {
    cli: joinOfScripts,
    hooks: beforeCommit(2, () =>
      rm(join(s.root, "assembly-work"), { recursive: true }),
    ),
  });
  await s.adopt(s.plan);
  await s.start(60);
  while (!s.dataset().job?.rebuildAttempts) {
    s.h.advanceClock(1000);
    await s.run();
  }
  s.h.sent.length = 0;
  await s.adopt(newScripts);
  s.h.advanceClock(1000);
  await s.run();
  await s.drain();
  await s.retryAfter(1000);
  assertGoneOn(s, 60, 3);
});

test("a join that stopped for good starts again with new scripts", async (t) => {
  const s = await setup(t, { cli: joinOfScripts });
  await s.adopt(s.plan);
  await s.start(60);
  while (s.dataset().job?.committedRecords !== 25) await s.run();
  s.h.sent.length = 0;
  const { job } = s.dataset();
  s.db
    .update(datasets)
    .set({ status: "failed", job: { ...job!, phase: "failed" } })
    .run();

  await s.adopt(newScripts);
  await s.run();
  await s.drain();
  assertGoneOn(s, 60, 2);
});

test("a transform added without a new version reaches the parcels stored before and after", async (t) => {
  const s = await setup(t);
  await s.start(60);
  while (s.dataset().job?.committedRecords !== 25) await s.run();
  const { datasets: _changed, ...added } = changedPlan();
  await s.adopt({ ...s.plan, ...added, configCommit: COMMIT_A });
  await s.run();
  await s.drain();
  assert.equal(s.joined().length, 60);
  for (const { archiveId } of s.joined())
    assert.deepEqual(
      s
        .stepsOf(archiveId)
        .map((x) => x.transformId)
        .sort(),
      ["enriched_new", "enriched_sales", "enriched_tax"],
    );
  assert.equal(s.dataset().status, "completed");
  assert.equal(s.node.joins, 1);
});

test("a page that the old version stores during the switch is refused", async (t) => {
  let page = 0;
  const s: Setup = await setup(t, {
    cli: joinOfVersion,
    hooks: {
      beforeRun: async (_service, _key, name) => {
        if (name === "commit-page" && ++page === 2) {
          s.h.sent.length = 0;
          await s.adopt(changedPlan());
        }
      },
    },
  });
  await s.start(60);
  while (page < 2) await s.runWith(s.plan);
  assert.equal(s.h.sent.length, 0);
  assert.equal(s.joined().length, 25);

  await s.run();
  await s.drain();
  assertJoinedOnce(s, 60);
  assert.equal(s.node.joins, 1);
});

for (const busyWith of ["stage-page", "prepare-assemble"])
  test(`parcels of an older version that come in during ${busyWith} are joined too`, async (t) => {
    let calls = 0;
    const s: Setup = await setup(t, {
      hooks: {
        beforeRun: async (_service, _key, name) => {
          if (name !== busyWith || ++calls !== 1) return;
          for (const source of ["assessor", "permits"]) {
            // Sorts before everything that was read.
            await s.deliver(source, ["P-OLD"], 61, 0);
            const { archiveId } = s
              .sourceRecords(source)
              .find((r) => r.recordIndex === 61)!;
            for (const table of [records, steps])
              s.db
                .update(table)
                .set({ configCommit: COMMIT_B })
                .where(eq(table.archiveId, archiveId))
                .run();
          }
          await s.adopt(s.plan);
        },
      },
    });
    await s.start(60);
    await s.drain();
    assert.equal(s.dataset().status, "completed");
    assert.deepEqual(
      s
        .joined()
        .map((r) => r.recordKey)
        .sort(),
      [...parcels(60), "P-OLD"].sort(),
    );
    assert.equal(s.deleted().length, 61);
  });

test("a source added to a finished join does not hold up the deletion of what was read", async (t) => {
  const s = await setup(t, { cli: joinOfVersion });
  await s.start(30);
  while (s.dataset().job?.phase !== "ack") await s.run();
  s.h.sent.length = 0;
  await s.adopt(changedPlan(["images", "assessor", "permits"]));
  await s.run();
  await s.drain();
  assertJoinedOnce(s, 30);
});

const restateBinary = process.env.RESTATE_SERVER;

test(
  "on a real Restate server the join survives the node being killed in every phase",
  { skip: !restateBinary, timeout: 90000 },
  async (t) => {
    const s = await setup(t);
    await s.fill(30);
    const { port, ingress, admin } = await startRestate(
      t,
      restateBinary!,
      await tmpRoot(t, "assembler-restate-"),
    );

    let node: ChildProcess;
    let stopped = false;
    const deaths: (string | null)[] = [];
    const spawnNode = () => {
      node = fork(join(import.meta.dirname, "assembler-node.ts"), [
        s.root,
        String(port + 3),
      ]);
      node.on("exit", (_code, signal) => {
        if (stopped) return;
        deaths.push(signal);
        spawnNode();
      });
    };
    spawnNode();
    t.after(async () => {
      stopped = true;
      const exit = once(node, "exit");
      node.kill("SIGKILL");
      await exit;
    });
    await once(node!, "message");
    const post = (url: string, body: unknown) =>
      fetch(url, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(body),
      });
    const registered = await post(admin + "/deployments", {
      uri: `http://127.0.0.1:${port + 3}/`,
    });
    assert.ok(registered.ok, await registered.text());
    const started = await post(ingress + "/Starter/start", {
      c: s.c,
      plan: s.plan,
      datasetId: DATASET,
    });
    assert.ok(started.ok);

    while (s.dataset().job?.phase !== "done") await wait(100, null, t);

    assert.deepEqual(
      deaths,
      PHASES.map(() => "SIGKILL"),
    );
    for (const phase of PHASES)
      assert.ok(existsSync(join(s.root, "killed-in-" + phase)), phase);
    const joined = s.joined();
    assert.deepEqual(
      joined.map((r) => r.recordKey),
      parcels(30),
    );
    assert.ok(joined.every((r) => r.runId === "asm-1" && zipOf(s, r)));
    for (const { archiveId } of joined)
      assert.deepEqual(
        s.stepsOf(archiveId).map((x) => [x.transformId, x.status]),
        [
          ["enriched_sales", "ready"],
          ["enriched_tax", "ready"],
        ],
      );
    for (const source of ["assessor", "permits"])
      for (const record of s.sourceRecords(source)) {
        assert.equal(s.assembleStep(record.archiveId).status, "completed");
        // The pass-through dataset still has to read the assessor's ZIPs.
        assert.equal(zipOf(s, record), source === "assessor");
      }
    const { status, attempts } = s.dataset();
    assert.deepEqual(
      { status, attempts },
      { status: "completed", attempts: 1 },
    );
    const shown = await post(`${ingress}/DatasetAssembler/${s.key}/status`, {});
    assert.equal(((await shown.json()) as AssemblyJobState).phase, "done");
    // One step stored all 30, and one call feeds everything that waits.
    const feeds = await readFile(join(s.root, "feeds"), "utf8");
    assert.equal(feeds, `12057 hillsborough ${COMMIT_A}\n`);
  },
);

test("DatasetAssembler commits assembled ZIPs via consuming hard link and recovers cleanly from mid-page corruption or replay", async (t) => {
  const scratchInodes = new Map<string, bigint>();
  let outDir = "";
  const s = await setup(t, {
    cli: async (args) => {
      const report = await joinByParcel(args);
      outDir = cliFlag(args, "--output");
      for (const entry of await readIndex(args)) {
        const st = await lstat(join(outDir, entry.archive), { bigint: true });
        scratchInodes.set(String(entry.record_key), st.ino);
      }
      return report;
    },
  });
  await s.start(4);
  await s.drain();

  assert.equal(s.node.joins, 1);
  const joined = s.joined();
  assert.equal(joined.length, 4);
  for (const rec of joined) {
    const storedStat = await lstat(join(s.root, rec.location), {
      bigint: true,
    });
    assert.equal(
      storedStat.ino,
      scratchInodes.get(rec.recordKey),
      `expected ${rec.recordKey} to reuse assembled scratch inode`,
    );
    assert.equal(storedStat.nlink, 1n);
  }

  // Tampering a scratch ZIP on disk (same size, flipped byte) after page 1
  // was committed still triggers a rebuild instead of committing corrupt data.
  let tamperedDir = "";
  const s2 = await setup(t, {
    cli: async (args) => {
      const report = await joinByParcel(args);
      tamperedDir = cliFlag(args, "--output");
      return report;
    },
    hooks: beforeCommit(2, async () => {
      const lines = (await readFile(join(tamperedDir, "index.jsonl"), "utf8"))
        .trimEnd()
        .split("\n")
        .map((l) => JSON.parse(l) as IndexLine);
      const target = join(tamperedDir, lines[25].archive);
      const buf = Buffer.from(await readFile(target));
      buf[0] ^= 0xff;
      await writeFile(target, buf);
    }),
  });
  await s2.start(27);
  await s2.drain();
  await s2.retryAfter(1000);
  await s2.retryAfter(1000);
  assert.equal((await s2.status())?.phase, "done");
  assert.equal(s2.node.joins, 2);
  assert.equal(s2.joined().length, 27);
  for (const rec of s2.joined()) {
    assert.equal(
      sha256(await readFile(join(s2.root, rec.location))),
      sha256(`joined:${rec.recordKey}:2`),
    );
  }
});

test("DatasetAssembler verifies and commits 100 and 101 record assemblies cleanly with per-page digest authentication", async (t) => {
  for (const total of [100, 101]) {
    const s = await setup(t);
    await s.start(total);
    await s.drain();
    assert.equal((await s.status())?.phase, "done", `count=${total}`);
    assert.equal(s.node.joins, 1, `count=${total}`);
    assert.equal(s.node.mostPuts, 25, "a page is stored at once");
    assert.equal(s.joined().length, total, `count=${total}`);
    assert.deepEqual(
      s.joined().map((r) => r.recordKey),
      parcels(total),
    );
  }
});

test("DatasetAssembler catches forward and backward equal-length index substitutions, fails closed on corrupt or truncated recovered storage, and preserves runId on first-page partial consumption failures", async (t) => {
  // 1. Forward (page 1: P-0001 <- P-0026) and backward (page 2: P-0026 <- P-0001)
  //    equal-length index substitutions are both caught before committing tampered records.
  for (const { commitPage, dst, src, retries, assertBeforeRetry } of [
    {
      commitPage: 1,
      dst: 0,
      src: 25,
      retries: 1,
      assertBeforeRetry: (joinedCount: number) =>
        assert.equal(
          joinedCount,
          0,
          "tampered page 1 must never commit before index authentication",
        ),
    },
    { commitPage: 2, dst: 25, src: 0, retries: 2 },
  ]) {
    let outDir = "";
    const s = await setup(t, {
      cli: async (args) => {
        const report = await joinByParcel(args);
        outDir = cliFlag(args, "--output");
        return report;
      },
      hooks: beforeCommit(commitPage, async () => {
        const idxPath = join(outDir, "index.jsonl");
        const lines = (await readFile(idxPath, "utf8")).trimEnd().split("\n");
        assert.equal(lines[dst].length, lines[src].length);
        lines[dst] = lines[src];
        await writeFile(idxPath, lines.join("\n") + "\n");
      }),
    });
    await s.start(27);
    await s.drain();
    assertBeforeRetry?.(s.joined().length);
    for (let i = 0; i < retries; i++) await s.retryAfter(1000);
    assert.equal((await s.status())?.phase, "done");
    assert.equal(s.node.joins, 2);
    assert.deepEqual(
      s.joined().map((r) => r.recordKey),
      parcels(27),
    );
  }

  // 2. Corrupt or 0-byte truncated consumed archive in permanent storage fails closed.
  for (const badBytes of ["corrupted-permanent-bytes", ""]) {
    const s2 = await setup(t, {
      hooks: beforeCommit(1, async () => {
        // Let entry check + record 0 pass, then abort before DB commit.
        s2.node.ownedChecks = 2;
      }),
    });
    await s2.start(2);
    await s2.drain();
    assert.equal(s2.joined().length, 0);
    const storedZipPath = join(
      s2.root,
      assembledArtifactKey({
        fips: s2.plan.fips,
        configCommit: COMMIT_A,
        datasetId: DATASET,
        runId: "asm-1",
        recordKey: parcels(2)[0],
      }),
    );
    await writeFile(storedZipPath, badBytes);
    s2.node.ownedChecks = Infinity;
    await s2.run();
    await s2.drain();
    assert.equal((await s2.status())?.phase, "failed");
    assert.equal(s2.dataset().status, "failed");
    assert.match(s2.dataset().lastError ?? "", /mismatch|conflict|empty/i);
  }

  // 3a. First-page partial consumption followed by missing second scratch ZIP
  //     OR missing index.jsonl recovers under asm-1 without orphaning artifacts.
  for (const deleteIndex of [false, true]) {
    let outDir3 = "";
    const s3 = await setup(t, {
      cli: async (args) => {
        const report = await joinByParcel(args);
        outDir3 = cliFlag(args, "--output");
        return report;
      },
      hooks: beforeCommit(1, async () => {
        // Consume record 0, then abort before record 1 commits.
        s3.node.ownedChecks = 2;
      }),
    });
    await s3.start(3);
    await s3.drain();
    assert.equal(s3.joined().length, 0);
    const lines3 = (await readFile(join(outDir3, "index.jsonl"), "utf8"))
      .trimEnd()
      .split("\n")
      .map((l) => JSON.parse(l) as IndexLine);
    await rm(join(outDir3, deleteIndex ? "index.jsonl" : lines3[1].archive));
    s3.node.ownedChecks = Infinity;
    await s3.run();
    await s3.drain();
    await s3.retryAfter(1000);
    await s3.retryAfter(1000);
    assert.equal((await s3.status())?.phase, "done");
    assert.equal(s3.dataset().attempts, 1);
    assert.deepEqual([...new Set(s3.joined().map((r) => r.runId))], ["asm-1"]);
    assert.equal(s3.joined().length, 3);
    const storedFiles = readdirSync(
      dirname(join(s3.root, s3.joined()[0].location)),
    );
    assert.equal(storedFiles.length, 3, "no orphaned asm-* files in storage");
  }

  // 3b. First-page SQLite transaction failure after consuming ZIPs preserves
  //     asm-1 and commits cleanly on retry with zero orphaned files.
  const s4 = await setup(t, {
    hooks: beforeCommit(1, async () => {
      const origTx = s4.db.transaction.bind(s4.db);
      let failedOnce = false;
      s4.db.transaction = ((...args: Parameters<typeof origTx>) => {
        if (!failedOnce) {
          failedOnce = true;
          throw Error("SQLITE_BUSY: database is locked");
        }
        return origTx(...args);
      }) as typeof s4.db.transaction;
    }),
  });
  await s4.start(3);
  await s4.drain();
  assert.equal(s4.joined().length, 0);
  await s4.retryAfter(1000);
  assert.equal((await s4.status())?.phase, "done");
  assert.equal(s4.dataset().attempts, 1);
  assert.equal(s4.node.joins, 1);
  assert.deepEqual([...new Set(s4.joined().map((r) => r.runId))], ["asm-1"]);
  assert.equal(s4.joined().length, 3);
  assert.equal(
    readdirSync(dirname(join(s4.root, s4.joined()[0].location))).length,
    3,
  );
});
