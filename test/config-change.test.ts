import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { and, asc, eq, getTableName, inArray, max } from "drizzle-orm";
import { readConfig, type SharedInputCountyConfig } from "../src/config.ts";
import { adoptConfig, neverAdopted, switchPlan } from "../src/config-change.ts";
import {
  isCurrentVersion,
  openCountyDb,
  threadsMayWrite,
  type CountyDb,
} from "../src/county-db.ts";
import { planFingerprint, type CountyPlan } from "../src/county-plan.ts";
import {
  county,
  datasets,
  publications,
  records,
  requests,
  sources,
  steps,
} from "../src/county-schema.ts";
import {
  buildConsumer,
  countyFromPlan,
  sha256Hex,
  assembledArchiveKey,
  assembledArtifactKey,
  sourceArchiveKey,
  sourceArtifactKey,
  sourceConsumersFromPlan,
  sourceRecordKey,
  transformArtifactKey,
  type ConsumerStatus,
} from "../src/input-state.ts";
import {
  publicationHandoffKey,
  validateHandoffInput,
} from "../src/publication-handoff.ts";
import { services } from "../src/services.ts";
import {
  COMMIT_A as A,
  COMMIT_B as B,
  COMMIT_C as C,
  watchSyncs,
} from "./shared-input-harness.ts";

const FIPS = "06067";

/** Sacramento as it was before the permits of the current year were added. */
const sacramento: CountyPlan = {
  version: 1,
  configCommit: A,
  state: "CA",
  county: "Sacramento",
  scriptCounty: "Sacramento",
  fips: FIPS,
  dataGroups: ["County", "Tax", "Property Improvement"],
  sources: {
    assessor: { mode: "direct", host: "assessor.example.gov" },
    permits: { mode: "list", host: "permits.example.com" },
  },
  datasets: {
    parcels: { sources: ["assessor"] },
    permits: { sources: ["permits"] },
  },
  transforms: {
    county: { dataset: "parcels" },
    tax: { dataset: "parcels" },
    permits: { dataset: "permits" },
  },
  publications: {
    County: ["county"],
    Tax: ["tax"],
    "Property Improvement": ["permits"],
  },
};
const withPermits = (configCommit: string): CountyPlan => ({
  ...sacramento,
  configCommit,
  sources: {
    ...sacramento.sources,
    permits_current: { mode: "list", host: "permits.example.com" },
  },
  datasets: {
    ...sacramento.datasets,
    permits_current: { sources: ["permits_current"] },
  },
  transforms: {
    ...sacramento.transforms,
    permits_current: { dataset: "permits_current" },
  },
  publications: {
    ...sacramento.publications,
    "Property Improvement": ["permits", "permits_current"],
  },
});

let clock = 1000;

async function openTestCounty(t: TestContext, root?: string) {
  root ??= await mkdtemp(join(tmpdir(), "config-change-"));
  const db = openCountyDb(root, FIPS);
  t.after(async () => {
    db.$client.close();
    await rm(root, { recursive: true, force: true });
  });
  clock = 1000;
  db.insert(county)
    .values({ ...countyFromPlan(sacramento), migratedAt: 1 })
    .run();
  return db;
}

const rowOf = (parcel: string) => JSON.stringify({ parcel });

/** A fetched parcel with one step per reader: completed, unless told otherwise. */
function addRecord(
  db: CountyDb,
  plan: CountyPlan,
  sourceId: string,
  parcel: string,
  options: {
    runId?: string;
    index?: number;
    steps?: Record<string, ConsumerStatus>;
    cleaned?: boolean;
  } = {},
) {
  const { runId = "list-1", steps: statuses = {}, cleaned = false } = options;
  const { fips, configCommit } = plan;
  const recordIndex = options.index ?? Number(parcel);
  const place = { fips, configCommit, sourceId, runId, recordIndex };
  const archiveId = sourceArchiveKey(place);
  const at = clock++;
  const record = {
    archiveId,
    ...place,
    kind: "source" as const,
    recordKey: sourceRecordKey({ sourceId, row: rowOf(parcel) }),
    row: rowOf(parcel),
    location: sourceArtifactKey(place),
    sha256: sha256Hex([archiveId]),
    bytes: 10,
    registeredAt: at,
    ...(cleaned && { cleanupPhase: "deleted" as const, cleanupUpdatedAt: at }),
  };
  db.insert(records).values(record).run();
  for (const spec of sourceConsumersFromPlan(plan, sourceId)) {
    const id = spec.kind === "transform" ? spec.transformId : spec.datasetId;
    const status = statuses[id] ?? "completed";
    const failed = ["failed", "blocked", "rejected"].includes(status);
    db.insert(steps)
      .values({
        archiveId,
        configCommit,
        ...buildConsumer(spec, at),
        status,
        attempts: status === "ready" ? 0 : 1,
        ...(failed && {
          reason: "BROKEN",
          lastError: "it broke",
          unknownAttempts: 2,
          retryAttempt: 3,
          nextRetryAt: at + 1e9,
        }),
        ...(status === "completed" && { completedAt: at }),
      })
      .run();
    if (spec.kind === "transform" && status === "completed")
      addOutput(db, plan, record, spec);
  }
  return archiveId;
}

function addOutput(
  db: CountyDb,
  plan: CountyPlan,
  record: { archiveId: string; recordKey: string; sourceId?: string },
  spec: { datasetId: string; transformId: string; publicationGroup: string },
  listedUnder = plan.configCommit,
) {
  const { fips, configCommit } = plan;
  const { publicationGroup, datasetId, transformId } = spec;
  const inputArchiveId = record.archiveId;
  const archive = {
    kind: "storage" as const,
    location: transformArtifactKey({
      fips,
      configCommit,
      inputArchiveId,
      ...spec,
    }),
    sha256: sha256Hex([configCommit, inputArchiveId, transformId]),
    bytes: 20,
  };
  const lineage = {
    inputArchiveId,
    inputKind: "source" as const,
    sourceId: record.sourceId,
    runId: "list-1",
    recordKey: record.recordKey,
  };
  const producer = {
    datasetId,
    transformId,
    scriptPath: transformId + "/handler.js",
    scriptSha256: sha256Hex([configCommit, transformId]),
  };
  const ids = validateHandoffInput(
    publicationHandoffKey(fips, publicationGroup),
    {
      county: countyFromPlan(plan),
      publicationGroup,
      configCommit,
      archive,
      producer,
      lineage,
      cliVersion: "1",
    },
  );
  const last = db
    .select({ position: max(publications.position) })
    .from(publications)
    .where(
      and(
        eq(publications.publicationGroup, publicationGroup),
        eq(publications.listedUnder, listedUnder),
      ),
    )
    .get()?.position;
  db.insert(publications)
    .values({
      ...ids,
      ...producer,
      publicationGroup,
      configCommit,
      listedUnder,
      position: (last ?? -1) + 1,
      location: archive.location,
      sha256: archive.sha256,
      bytes: archive.bytes,
      lineage,
      owner: "studio",
      generation: 1,
      cliVersion: "1",
      recordedAt: clock++,
    })
    .run();
}

function addRequest(
  db: CountyDb,
  plan: CountyPlan,
  sourceId: string,
  parcel: string,
  values: Partial<typeof requests.$inferInsert> = {},
) {
  const row = rowOf(parcel);
  db.insert(requests)
    .values({
      sourceId,
      configCommit: plan.configCommit,
      runId: "list-1",
      recordIndex: Number(parcel),
      recordKey: sourceRecordKey({ sourceId, row }),
      row,
      ...values,
    })
    .run();
}

function setProgress(
  db: CountyDb,
  plan: CountyPlan,
  sourceId: string,
  progress: (typeof sources.$inferSelect)["progress"],
) {
  const { configCommit } = plan;
  const { mode, host } = plan.sources[sourceId];
  db.insert(sources)
    .values({
      sourceId,
      configCommit,
      progress: { sourceId, mode, host, configCommit, ...progress },
    })
    .run();
}

/** Everything the node works with under one version, without the version. */
function workUnder(db: CountyDb, commit: string) {
  const bare = <T extends { configCommit?: string }>({
    configCommit: _commit,
    ...row
  }: T) => row;
  return {
    sources: db
      .select()
      .from(sources)
      .where(eq(sources.configCommit, commit))
      .orderBy(asc(sources.sourceId))
      .all()
      .map(({ progress, sourceId }) => ({
        sourceId,
        progress: bare(progress),
      })),
    requests: db
      .select()
      .from(requests)
      .where(eq(requests.configCommit, commit))
      .orderBy(asc(requests.sourceId), asc(requests.recordIndex))
      .all()
      .map(bare),
    records: db
      .select()
      .from(records)
      .where(eq(records.configCommit, commit))
      .orderBy(asc(records.archiveId))
      .all()
      .map(bare),
    steps: db
      .select()
      .from(steps)
      .where(eq(steps.configCommit, commit))
      .orderBy(asc(steps.archiveId), asc(steps.consumerId))
      .all()
      .map(({ madeCommit: _made, ...step }) => bare(step)),
    outputs: outputsUnder(db, commit).map(
      ({ listedUnder: _listed, ...output }) => output,
    ),
    datasets: db
      .select()
      .from(datasets)
      .where(eq(datasets.configCommit, commit))
      .orderBy(asc(datasets.datasetId))
      .all()
      .map(bare),
  };
}

const outputsUnder = (db: CountyDb, commit: string) =>
  db
    .select()
    .from(publications)
    .where(eq(publications.listedUnder, commit))
    .orderBy(asc(publications.publicationGroup), asc(publications.position))
    .all();

/** Per reader: the status of each parcel's step under a version. */
function statuses(db: CountyDb, commit: string) {
  const found: Record<string, Record<string, string>> = {};
  for (const { records: record, steps: step } of db
    .select()
    .from(steps)
    .innerJoin(records, eq(records.archiveId, steps.archiveId))
    .where(
      and(eq(steps.configCommit, commit), eq(records.configCommit, commit)),
    )
    .orderBy(asc(records.recordKey))
    .all())
    (found[step.transformId ?? step.datasetId] ??= {})[
      record.row ? JSON.parse(record.row).parcel : record.recordKey
    ] = step.status;
  return found;
}

/** A county halfway: finished, waiting and failed work, and parcels to fetch. */
function halfway(db: CountyDb, plan = sacramento) {
  setProgress(db, plan, "assessor", {
    list: "list-1",
    expected: 5,
    prepared: 3,
    blockedUntil: 77,
  });
  setProgress(db, plan, "permits", { pass: "1", cursor: "2026-05-01" });
  addRecord(db, plan, "assessor", "1", { cleaned: true });
  addRecord(db, plan, "assessor", "2", { steps: { tax: "ready" } });
  addRecord(db, plan, "permits", "3", { runId: "2026-05-02-backfill-1" });
  addRequest(db, plan, "assessor", "4", {
    attempts: 2,
    nextRetryAt: 99,
    lastError: "HTTP 500",
  });
  addRequest(db, plan, "assessor", "5");
}

test("a new permit source leaves all existing work as it was", async (t) => {
  const db = await openTestCounty(t);
  halfway(db);
  const before = workUnder(db, A);
  const synced: unknown[] = [];
  watchSyncs(t, () => synced.push(workUnder(db, B)));

  const next = withPermits(B);
  await adoptConfig(db, next, sacramento);
  // Adopting again when nothing has to move still runs the durability sync.
  await adoptConfig(db, next, sacramento);

  assert.deepEqual(synced, [before, before], "one sync per adoption");
  assert.deepEqual(workUnder(db, B), before);
  // Which version made an output is history.
  assert.ok(outputsUnder(db, B).every((o) => o.configCommit === A));
  assert.deepEqual(workUnder(db, A), {
    sources: [],
    requests: [],
    records: [],
    steps: [],
    outputs: [],
    datasets: [],
  });
  assert.equal(db.select().from(county).get()?.configCommit, B);
});

/** The same ids with other scripts: the plan cannot tell the difference. */
const under = (configCommit: string, plan = sacramento) => ({
  ...plan,
  configCommit,
});

test("a changed script repeats nothing that is finished and gives failed work another try", async (t) => {
  const db = await openTestCounty(t);
  halfway(db);
  addRecord(db, sacramento, "assessor", "6", {
    steps: { county: "blocked", tax: "rejected" },
  });
  addRecord(db, sacramento, "assessor", "7", {
    steps: { county: "failed", tax: "skipped" },
  });
  const before = outputsUnder(db, A);

  await adoptConfig(db, under(B), sacramento);

  assert.deepEqual(statuses(db, B), {
    // A failed step stays a due retry, which waits less than an old reject.
    county: { 1: "completed", 2: "completed", 6: "ready", 7: "failed" },
    tax: { 1: "completed", 2: "ready", 6: "ready", 7: "skipped" },
    permits: { 3: "completed" },
  });
  const retried = db
    .select()
    .from(steps)
    .where(inArray(steps.status, ["ready", "failed"]))
    .all()
    .filter((s) => s.attempts);
  assert.equal(retried.length, 3);
  for (const step of retried)
    assert.deepEqual(
      [
        step.reason,
        step.lastError,
        step.unknownAttempts,
        step.retryAttempt,
        step.nextRetryAt,
      ],
      [null, null, null, null, null],
    );
  assert.equal(db.$count(requests, eq(requests.configCommit, B)).sync(), 2);
  assert.deepEqual(
    outputsUnder(db, B).map((o) => o.scriptSha256),
    before.map((o) => o.scriptSha256),
  );
});

const withSales = (configCommit: string): CountyPlan => ({
  ...sacramento,
  configCommit,
  transforms: { ...sacramento.transforms, sales: { dataset: "parcels" } },
  publications: { ...sacramento.publications, "Sales History": ["sales"] },
});

// More data groups give a new plan even when no new version came out.
for (const [version, commit] of [
  ["with a new version", B],
  ["without a new version", A],
])
  test(`a new transform ${version} catches up on finished records, and fetches only those whose ZIP is gone`, async (t) => {
    const db = await openTestCounty(t);
    halfway(db);
    const deleted = db
      .select()
      .from(records)
      .where(eq(records.cleanupPhase, "deleted"))
      .get()!;

    await adoptConfig(db, withSales(commit), sacramento);

    assert.deepEqual(statuses(db, commit), {
      county: { 1: "completed", 2: "completed" },
      tax: { 1: "completed", 2: "ready" },
      permits: { 3: "completed" },
      sales: { 1: "pending", 2: "ready" },
    });
    const open = db.select().from(requests).all();
    assert.deepEqual(
      open.filter((r) => r.archiveId).map((r) => [r.archiveId, r.row]),
      [[deleted.archiveId, deleted.row]],
    );
    assert.equal(open.length, 3);
    assert.equal(db.$count(records).sync(), 3);

    // Once nobody plans it any more, there is nothing left to fetch for it.
    await adoptConfig(db, under(C), withSales(commit));
    assert.equal(db.$count(requests, eq(requests.configCommit, C)).sync(), 2);
  });

test("a parcel fetched under two versions goes on as one", async (t) => {
  const db = await openTestCounty(t);
  const second = under(B);
  setProgress(db, sacramento, "assessor", { list: "list-1", prepared: 3 });
  setProgress(db, second, "assessor", { list: "list-1", prepared: 1 });
  for (const parcel of ["1", "2", "3"])
    addRecord(db, sacramento, "assessor", parcel);
  addRecord(db, second, "assessor", "1", { steps: { tax: "ready" } });
  for (const parcel of ["2", "3", "4"])
    addRequest(db, second, "assessor", parcel);
  addRequest(db, sacramento, "assessor", "4");

  await adoptConfig(db, under(C), second);

  assert.deepEqual(statuses(db, C), {
    county: { 1: "completed", 2: "completed", 3: "completed" },
    tax: { 1: "ready", 2: "completed", 3: "completed" },
  });
  // Only the parcel nobody has is still to be fetched.
  const open = db
    .select()
    .from(requests)
    .where(eq(requests.configCommit, C))
    .all();
  assert.deepEqual(
    open.map((r) => r.row),
    [rowOf("4")],
  );
  assert.equal(workUnder(db, C).sources[0].progress.prepared, 1);
  // One output per parcel and group, the newest, numbered without a gap.
  const outputs = outputsUnder(db, C);
  assert.deepEqual(
    outputs.map((o) => [o.publicationGroup, o.position]),
    [
      ["County", 0],
      ["County", 1],
      ["County", 2],
      ["Tax", 0],
      ["Tax", 1],
      ["Tax", 2],
    ],
  );
  assert.equal(new Set(outputs.map((o) => o.slotId)).size, 6);
  assert.equal(outputs.filter((o) => o.configCommit === B).length, 1);
  // Nothing is lost.
  assert.equal(db.$count(records).sync(), 4);
  assert.equal(db.$count(publications).sync(), 7);

  // The set-aside double does not come back with its old version.
  await adoptConfig(db, sacramento, under(C));
  assert.equal(workUnder(db, A).records.length, 3);
});

for (const fetched of [true, false])
  test(`a bulk file of an older version is ${fetched ? "set aside if the current one has its own" : "used instead of fetching it again"}`, async (t) => {
    const db = await openTestCounty(t);
    const bulk = (commit: string) => ({
      ...under(commit, duval),
      sources: {
        ...duval.sources,
        clerk: { ...duval.sources.clerk, mode: "bulk" as const },
      },
    });
    // Its row names the run, so the file has another key under each version.
    const parcel = (commit: string) => `file of ${commit}`;
    const add = (commit: string) =>
      addRecord(db, bulk(commit), "clerk", parcel(commit), {
        runId: "bulk-" + commit,
        index: 1,
      });
    const old = add(A);
    setProgress(db, bulk(A), "clerk", { bulkDone: true });
    setProgress(db, bulk(B), "clerk", { bulkDone: fetched });
    const kept = fetched ? add(B) : old;
    if (!fetched)
      addRequest(db, bulk(B), "clerk", parcel(B), {
        runId: "bulk-" + B,
        recordIndex: 1,
      });

    await adoptConfig(db, bulk(B), bulk(B));

    const now = db
      .select()
      .from(records)
      .where(eq(records.configCommit, B))
      .all();
    assert.deepEqual(
      now.map((r) => r.archiveId),
      [kept],
    );
    // One step: the join reads the file once.
    assert.deepEqual(
      workUnder(db, B).steps.map((s) => s.archiveId),
      [kept],
    );
    assert.equal(db.$count(requests).sync(), 0);
    assert.equal(db.$count(records).sync(), fetched ? 2 : 1);
  });

test("a window that was mined again on purpose keeps both records and its open rows", async (t) => {
  const db = await openTestCounty(t);
  setProgress(db, sacramento, "permits", { pass: "2" });
  addRecord(db, sacramento, "permits", "1", { runId: "2026-05-01-backfill-1" });
  addRecord(db, sacramento, "permits", "2", { runId: "2026-05-01-backfill-1" });
  addRecord(db, sacramento, "permits", "1", { runId: "2026-05-01-backfill-2" });
  addRequest(db, sacramento, "permits", "2", {
    runId: "2026-05-01-backfill-2",
  });
  await adoptConfig(db, under(B), sacramento);
  assert.equal(workUnder(db, B).records.length, 3);
  assert.equal(workUnder(db, B).requests.length, 1);
});

test("a source on another host keeps its records and lists again", async (t) => {
  const db = await openTestCounty(t);
  halfway(db);
  const moved = {
    ...under(B),
    sources: {
      assessor: sacramento.sources.assessor,
      permits: { mode: "list" as const, host: "new.example.com" },
    },
  };
  addRequest(db, sacramento, "permits", "8");
  const counted = {
    sourceId: "permits",
    mode: "list" as const,
    expected: 5,
    prepared: 3,
  };
  db.update(sources)
    .set({ progress: { ...counted, configCommit: A, cursor: "2026-01-01" } })
    .where(eq(sources.sourceId, "permits"))
    .run();
  const before = workUnder(db, A);

  await adoptConfig(db, moved, sacramento);

  const after = workUnder(db, B);
  assert.deepEqual(after.records, before.records);
  assert.deepEqual(after.steps, before.steps);
  assert.deepEqual(
    after.requests,
    before.requests.filter((r) => r.sourceId === "assessor"),
  );
  assert.deepEqual(after.sources, [
    before.sources[0],
    {
      sourceId: "permits",
      // The counts stay until there are new ones.
      progress: { ...counted, host: "new.example.com", relisting: true },
    },
  ]);
});

test("a source that returns on another host lists again", async (t) => {
  const db = await openTestCounty(t);
  halfway(db);
  const host = "permits.example.com";
  db.update(sources)
    .set({ progress: { mode: "list", host, cursor: "2026-01-01" } })
    .where(eq(sources.sourceId, "permits"))
    .run();
  const { permits: _, ...others } = sacramento.sources;
  const without: CountyPlan = {
    ...under(B),
    sources: others,
    datasets: { parcels: sacramento.datasets.parcels },
    transforms: { county: { dataset: "parcels" }, tax: { dataset: "parcels" } },
    publications: { County: ["county"], Tax: ["tax"] },
  };
  await adoptConfig(db, without, sacramento);
  const back = under(C);
  await adoptConfig(
    db,
    {
      ...back,
      sources: {
        ...others,
        permits: { mode: "list", host: "new.example.com" },
      },
    },
    without,
  );
  const { progress } = workUnder(db, C).sources[1];
  assert.equal(progress.relisting, true);
  assert.equal(progress.cursor, undefined);
});

test("a source that is mined in another way is listed again, except as one file", async (t) => {
  const db = await openTestCounty(t);
  halfway(db);
  const mined = (mode: "direct" | "bulk", commit: string) => ({
    ...under(commit),
    sources: {
      ...sacramento.sources,
      permits: { ...sacramento.sources.permits, mode },
    },
  });
  const progress = (commit: string) =>
    workUnder(db, commit).sources[1].progress;
  await adoptConfig(db, mined("direct", B), sacramento);
  assert.deepEqual(progress(B), {
    sourceId: "permits",
    mode: "direct",
    host: "permits.example.com",
    relisting: true,
  });
  // A bulk source has nothing to list: it fetches its file if it has none.
  await adoptConfig(db, mined("bulk", C), mined("direct", B));
  assert.deepEqual(progress(C), { ...progress(C), mode: "bulk" });
  assert.equal(workUnder(db, C).records.length, 3);
});

test("a source and a transform that were taken out go on where they were when they return", async (t) => {
  const db = await openTestCounty(t);
  halfway(db);
  addRequest(db, sacramento, "permits", "8", { attempts: 1 });
  addRecord(db, sacramento, "permits", "9", { steps: { permits: "ready" } });
  const before = workUnder(db, A);
  const without: CountyPlan = {
    ...under(B),
    sources: { assessor: sacramento.sources.assessor },
    datasets: { parcels: sacramento.datasets.parcels },
    transforms: { county: { dataset: "parcels" } },
    publications: { County: ["county"] },
  };

  await adoptConfig(db, without, sacramento);
  assert.deepEqual(statuses(db, B), {
    county: { 1: "completed", 2: "completed" },
  });
  assert.equal(outputsUnder(db, B).length, 2);

  await adoptConfig(db, under(C), without);
  assert.deepEqual(workUnder(db, C), before);
});

test("going back to an earlier version repeats nothing", async (t) => {
  const db = await openTestCounty(t);
  halfway(db);
  const before = workUnder(db, A);
  await adoptConfig(db, withPermits(B), sacramento);
  // A revert is a new commit with the old content, or the same one again.
  await adoptConfig(db, under(C), withPermits(B));
  assert.deepEqual(workUnder(db, C), before);
  await adoptConfig(db, sacramento, under(C));
  assert.deepEqual(workUnder(db, A), before);
  // Adopting what is already in use changes nothing either.
  await adoptConfig(db, sacramento, sacramento);
  assert.deepEqual(workUnder(db, A), before);
});

/** Duval as it was: deeds are joined from two sources. */
const duval: CountyPlan = {
  ...sacramento,
  sources: {
    clerk: { mode: "list", host: "clerk.example.gov" },
    images: { mode: "list", host: "images.example.gov" },
  },
  datasets: { deeds: { sources: ["clerk", "images"], assemble: "join" } },
  transforms: { sales: { dataset: "deeds" } },
  publications: { "Sales History": ["sales"] },
};
const freshJob = {
  attempts: 1,
  sourceIdx: 0,
  sourceOffset: 0,
  commitOffset: 0,
  committedRecords: 0,
  ackSourceIdx: 0,
  ackOffset: 0,
};

/** Two parcels from each source, and as many joined ones as asked for. */
function joinedCounty(
  db: CountyDb,
  joined: string[],
  row: Partial<typeof datasets.$inferInsert>,
  plan = duval,
) {
  const { fips, configCommit } = plan;
  for (const sourceId of ["clerk", "images"]) {
    setProgress(db, plan, sourceId, { pass: "1" });
    for (const parcel of ["1", "2"])
      addRecord(db, plan, sourceId, parcel, {
        steps: { deeds: row.status === "completed" ? "completed" : "pending" },
      });
  }
  db.insert(datasets)
    .values({
      datasetId: "deeds",
      configCommit,
      sources: ["clerk", "images"],
      transforms: [{ transformId: "sales", publicationGroup: "Sales History" }],
      completedSources: { clerk: 5, images: 6 },
      assembler: "join",
      attempts: 1,
      snapshotCounts: { clerk: 2, images: 2 },
      ...row,
    })
    .run();
  for (const recordKey of joined) {
    const place = {
      fips,
      configCommit,
      datasetId: "deeds",
      runId: "asm-1",
      recordKey,
    };
    const archiveId = assembledArchiveKey(place);
    const record = { ...place, archiveId };
    db.insert(records)
      .values({
        ...record,
        kind: "assembled",
        location: assembledArtifactKey(place),
        sha256: sha256Hex([archiveId]),
        bytes: 10,
        registeredAt: clock++,
      })
      .run();
    const spec = {
      kind: "transform" as const,
      datasetId: "deeds",
      transformId: "sales",
      publicationGroup: "Sales History",
    };
    db.insert(steps)
      .values({
        archiveId,
        configCommit,
        ...buildConsumer(spec, clock),
        status: "completed",
        attempts: 1,
      })
      .run();
    addOutput(db, plan, record, spec);
  }
}

test("a changed assembler does not repeat a finished join", async (t) => {
  const db = await openTestCounty(t);
  joinedCounty(db, ["deed-1", "deed-2"], {
    status: "completed",
    completedAt: 9,
    job: { ...freshJob, runId: "asm-1", phase: "done" },
  });
  const { datasets: before, ...others } = workUnder(db, A);
  const plan = under(B, {
    ...duval,
    datasets: { deeds: { sources: ["clerk", "images"], assemble: "join_v2" } },
  });

  await adoptConfig(db, plan, duval);

  const { datasets: after, ...rest } = workUnder(db, B);
  assert.deepEqual(rest.records, others.records);
  assert.deepEqual(rest.outputs, others.outputs);
  assert.deepEqual(
    rest.steps.map((s) => s.status),
    others.steps.map((s) => s.status),
  );
  assert.deepEqual(after, [
    {
      ...before[0],
      assembler: "join_v2",
      job: { ...before[0].job, joinedBy: A },
    },
  ]);

  // The files stay where the join made them, however often the version changes.
  await adoptConfig(db, under(C, duval), plan);
  assert.equal(
    (workUnder(db, C).datasets[0].job as { joinedBy?: string }).joinedBy,
    A,
  );
});

test("an unfinished join reads its inputs again with the new version and keeps what it stored", async (t) => {
  const db = await openTestCounty(t);
  joinedCounty(db, ["deed-1"], {
    status: "running",
    lastError: "it broke",
    job: {
      ...freshJob,
      runId: "asm-1",
      phase: "assemble", // again, after its files were lost
      rebuildAttempts: 1,
      committedRecords: 1,
    },
  });
  const before = workUnder(db, A);

  await adoptConfig(db, under(B, duval), duval);

  const after = workUnder(db, B);
  assert.deepEqual(after.records, before.records);
  assert.deepEqual(after.steps, before.steps);
  assert.deepEqual(after.outputs, before.outputs);
  const [row] = after.datasets;
  assert.equal(row.status, "ready");
  assert.equal(row.job, null);
  assert.equal(row.snapshotCounts, null);
  assert.equal(row.lastError, null);
  // The number of the next try, which its records are named after.
  assert.equal(row.attempts, 1);
  assert.deepEqual(row.completedSources, { clerk: 5, images: 6 });
});

test("a join that is still reading starts again when older records come in", async (t) => {
  const db = await openTestCounty(t);
  joinedCounty(
    db,
    [],
    { status: "running", job: { ...freshJob, runId: "asm-1", phase: "stage" } },
    under(B, duval),
  );
  addRecord(db, duval, "clerk", "3", { steps: { deeds: "pending" } });

  await adoptConfig(db, under(B, duval), under(B, duval));

  const [join] = workUnder(db, B).datasets;
  assert.equal(join.status, "ready");
  assert.equal(join.job, null);
  assert.equal(join.snapshotCounts, null);
});

test("an unfinished join waits for a source that lists again or is new", async (t) => {
  const db = await openTestCounty(t);
  joinedCounty(db, [], { status: "ready" });
  const plan: CountyPlan = {
    ...under(B, duval),
    sources: {
      clerk: { mode: "list", host: "new.example.gov" },
      images: duval.sources.images,
      index: { mode: "bulk", host: "clerk.example.gov" },
    },
    datasets: {
      deeds: { sources: ["clerk", "images", "index"], assemble: "join" },
    },
  };

  await adoptConfig(db, plan, duval);

  const [row] = workUnder(db, B).datasets;
  assert.equal(row.status, "waiting");
  assert.deepEqual(row.completedSources, { images: 6 });
  assert.deepEqual(row.sources, ["clerk", "images", "index"]);
});

/** Sacramento and Duval in one, with work under two earlier versions. */
const everything = (configCommit: string, plan = sacramento): CountyPlan => ({
  ...plan,
  configCommit,
  sources: { ...plan.sources, ...duval.sources },
  datasets: { ...plan.datasets, ...duval.datasets },
  transforms: {
    ...plan.transforms,
    ...withSales(B).transforms,
    ...duval.transforms,
  },
  publications: { ...plan.publications, ...duval.publications },
});
function busyCounty(db: CountyDb) {
  const [first, second] = [everything(A), everything(B)];
  halfway(db, first);
  addRecord(db, first, "assessor", "6", { steps: { county: "blocked" } });
  joinedCounty(db, ["deed-1"], { status: "running", job: freshJob }, first);
  setProgress(db, second, "assessor", { list: "list-1", prepared: 2 });
  setProgress(db, second, "permits", { pass: "1", cursor: "2026-06-01" });
  addRecord(db, second, "assessor", "1", { steps: { tax: "failed" } });
  addRecord(db, second, "assessor", "5", { cleaned: true });
  addRequest(db, second, "assessor", "2");
  addRequest(db, second, "assessor", "4", { attempts: 1 });
  return { second, next: everything(C, withPermitsAndRolls) };
}
/** One transform more, on a source with a cleaned-up ZIP. */
const withPermitsAndRolls: CountyPlan = {
  ...withPermits(C),
  transforms: { ...withPermits(C).transforms, rolls: { dataset: "parcels" } },
  publications: { ...withPermits(C).publications, Tax: ["tax", "rolls"] },
};
const allRows = (db: CountyDb) =>
  [sources, requests, records, steps, datasets, publications].map((table) =>
    db.$client
      .prepare(`SELECT * FROM ${getTableName(table)}`)
      .all()
      .map((row) => JSON.stringify(row))
      .sort(),
  );

/** Switches until a number of writes are done; false if that was all of them. */
function crashesAfter(
  writes: number,
  db: CountyDb,
  next: CountyPlan,
  before: CountyPlan,
  change: (...args: [CountyDb, CountyPlan, CountyPlan]) => Promise<unknown> = (
    ...args
  ) => adoptConfig(...args, 1),
) {
  let left = writes;
  const crashing = new Proxy(db, {
    get(target, name) {
      const value = Reflect.get(target, name);
      if (!["transaction", "update"].includes(String(name))) return value;
      if (!left--) throw Error("crash");
      return value.bind(target);
    },
  });
  return change(crashing, next, before).then(
    () => false,
    (e) => {
      assert.equal(e.message, "crash");
      return true;
    },
  );
}

test("the publisher's place in a list of outputs stays right when a change is taken back", async (t) => {
  const tax = {
    datasetId: "parcels",
    transformId: "tax",
    publicationGroup: "Tax",
  };
  const place = (o: { workId: string; position: number }) => [
    o.workId,
    o.position,
  ];
  for (let writes = 0; ; writes++) {
    const db = await openTestCounty(t);
    halfway(db);
    // An operator had this output made again; both stay in the list.
    const [first] = db.select().from(records).all();
    const record = { ...first, sourceId: "assessor" };
    addOutput(db, under("d".repeat(40)), record, tax, A);
    addRecord(db, sacramento, "assessor", "6");
    const before = outputsUnder(db, A);
    assert.equal(before.filter((o) => o.publicationGroup === "Tax").length, 3);

    const crashed = await crashesAfter(writes, db, under(B), sacramento);
    if (!crashed) {
      assert.deepEqual(outputsUnder(db, B).map(place), before.map(place));
      addOutput(db, under(B), record, tax);
    }
    await adoptConfig(db, sacramento, crashed ? sacramento : under(B), 1);
    const after = outputsUnder(db, A);
    // What came since is behind everything that was there.
    assert.deepEqual(
      after.slice(0, before.length).map(place),
      before.map(place),
    );
    assert.equal(after.length, before.length + (crashed ? 0 : 1));
    if (!crashed) break;
  }
});

test("a switch cut short between any two writes ends the same when it runs again", async (t) => {
  t.mock.timers.enable({ apis: ["Date"], now: 5000 });
  const whole = await openTestCounty(t);
  const { second, next } = busyCounty(whole);
  await adoptConfig(whole, next, second, 1);
  const expected = allRows(whole);

  for (let writes = 0; ; writes++) {
    const db = await openTestCounty(t);
    busyCounty(db);
    if (!(await crashesAfter(writes, db, next, second))) {
      assert.ok(writes > 40, `only ${writes} writes`);
      break;
    }
    await adoptConfig(db, next, second, 1);
    assert.deepEqual(allRows(db), expected, `crash after ${writes} writes`);
  }
});

test("rows that a cut short move left behind are still moved, whatever comes next", async (t) => {
  const first = everything(A);
  for (const next of [under(B, first), first, under(C, first)]) {
    const db = await openTestCounty(t);
    halfway(db, first);
    const parcels = db.$count(records).sync();
    // The first change after the migration goes to the plan that is pinned.
    const pinned = under(B, first);
    assert.equal(await crashesAfter(1, db, pinned, pinned, switchPlan), true);

    const now = await switchPlan(db, next, pinned, true);

    assert.equal(now.scriptsCommit, undefined);
    assert.equal(workUnder(db, next.configCommit).records.length, parcels);
    assert.equal(isCurrentVersion(db, now), true);
  }
});

test("the same scripts again, as after other settings, try nothing again", async (t) => {
  const db = await openTestCounty(t);
  halfway(db);
  addRecord(db, sacramento, "assessor", "6", { steps: { tax: "rejected" } });
  await adoptConfig(db, sacramento);
  const now = await switchPlan(db, under(B), sacramento);
  db.update(steps).set({ status: "rejected" }).run();
  // The next scripts were taken back before the county ran them.
  assert.equal(await crashesAfter(1, db, under(C), now, switchPlan), true);
  assert.equal(isCurrentVersion(db, now), false);

  assert.deepEqual(await switchPlan(db, under(B), now), now);

  assert.equal(isCurrentVersion(db, now), true);
  assert.equal(
    db.$count(steps, eq(steps.status, "rejected")).sync(),
    db.$count(steps).sync(),
  );
});

test("rows move if something new reads what is there, or has the name of something older", async (t) => {
  const overOldSource = (commit: string): CountyPlan => ({
    ...withPermits(commit),
    datasets: {
      ...sacramento.datasets,
      permits_current: { sources: ["permits"] },
    },
  });
  const next = withPermits(B);
  const former = withPermits(C);
  const cases: [CountyPlan, before?: (db: CountyDb) => unknown][] = [
    [withSales(B)], // A transform of a dataset that is there.
    [overOldSource(B)],
    [next, (db) => addRecord(db, former, "permits_current", "8", {})],
    [next, (db) => setProgress(db, former, "permits_current", { pass: "1" })],
    // Another source had delivered for the same transform.
    [next, (db) => addRecord(db, overOldSource(C), "permits", "8", {})],
  ];
  for (const [i, [plan, before]] of cases.entries()) {
    const db = await openTestCounty(t);
    halfway(db);
    await adoptConfig(db, sacramento);
    before?.(db);
    const now = await switchPlan(db, plan, sacramento);
    assert.equal(now.scriptsCommit, undefined, `case ${i}`);
  }
});

test("a new plan with the rows' own scripts again tries what others had failed", async (t) => {
  const db = await openTestCounty(t);
  halfway(db);
  await adoptConfig(db, sacramento);
  const now = await switchPlan(db, under(B), sacramento);
  const tax = eq(steps.transformId, "tax");
  db.update(steps).set({ status: "blocked" }).where(tax).run();
  await switchPlan(db, withSales(A), now);
  assert.equal(db.$count(steps, eq(steps.status, "blocked")).sync(), 0);
});

test("a county whose plan an earlier release took back goes on", async (t) => {
  const { db, pass, plan, tick } = await settledNode(t);
  plan(sacramento);
  await pass();
  // What a rollback leaves: rows and plan of A, but the row of B's scripts.
  await switchPlan(db, under(B), sacramento);
  assert.equal(isCurrentVersion(db, sacramento), false);
  tick(A_DAY); // Until then its sources are busy.
  assert.deepEqual(versionsIn(await pass()), [A, undefined]);
  assert.equal(isCurrentVersion(db, sacramento), true);
});

test("new scripts try the rejected steps of joined records again", async (t) => {
  const db = await openTestCounty(t);
  joinedCounty(db, ["deed-1"], { status: "completed" });
  await adoptConfig(db, duval);
  const joined = eq(steps.transformId, "sales");
  db.update(steps).set({ status: "rejected" }).where(joined).run();
  await switchPlan(db, under(B, duval), duval);
  assert.equal(db.select().from(steps).where(joined).get()!.status, "ready");
});

for (const [how, rowsMove] of [
  ["alone", false],
  ["that move the rows", true],
] as const)
  test(`new scripts ${how} let downloads that were given up be tried again, and no others`, async (t) => {
    const db = await openTestCounty(t);
    halfway(db);
    await adoptConfig(db, sacramento);
    db.delete(requests).run();
    const later = { attempts: 13, nextRetryAt: 9e12 };
    addRequest(db, sacramento, "assessor", "8", { ...later, gaveUpAt: 5 });
    addRequest(db, sacramento, "assessor", "9", later);
    await switchPlan(db, under(B), sacramento, rowsMove);
    assert.deepEqual(
      db
        .select()
        .from(requests)
        .orderBy(asc(requests.recordIndex))
        .all()
        .map((r) => [r.recordIndex, r.nextRetryAt, r.gaveUpAt]),
      [
        [8, 0, 5],
        [9, 9e12, null],
      ],
    );
  });

test("new scripts cut short between any two writes end the same when they run again, or when the rows move after all", async (t) => {
  t.mock.timers.enable({ apis: ["Date"], now: 5000 });
  const first = everything(A);
  const partlyFailed = async () => {
    const db = await openTestCounty(t);
    halfway(db);
    joinedCounty(db, ["deed-1"], { status: "failed", job: freshJob }, first);
    addRecord(db, first, "assessor", "6", { steps: { county: "blocked" } });
    await adoptConfig(db, first);
    db.update(datasets).set({ status: "failed", lastError: "x" }).run();
    db.update(steps)
      .set({ status: "rejected" })
      .where(eq(steps.transformId, "tax"))
      .run();
    return db;
  };
  const whole = await partlyFailed();
  const next = await switchPlan(whole, everything(B), first);
  assert.deepEqual(versionsIn({ plan: next }), [A, B]);
  const moved = await partlyFailed();
  await adoptConfig(moved, everything(C), first);

  for (let writes = 0; ; writes++) {
    const db = await partlyFailed();
    const args = [writes, db, everything(B), first] as const;
    if (!(await crashesAfter(...args, switchPlan))) {
      assert.equal(writes, 4);
      break;
    }
    assert.equal(isCurrentVersion(db, first), writes === 0);
    await switchPlan(db, everything(B), first);
    assert.deepEqual(allRows(db), allRows(whole), `after ${writes} writes`);

    // Instead of the same scripts again, a move.
    const back = await partlyFailed();
    await crashesAfter(writes, back, everything(B), first, switchPlan);
    await adoptConfig(back, everything(C), first);
    assert.deepEqual(allRows(back), allRows(moved));
  }
});

test("work of the old version is refused before the first row moves", async (t) => {
  const db = await openTestCounty(t);
  halfway(db);
  const switched = adoptConfig(db, under(B), sacramento, 1);
  assert.equal(isCurrentVersion(db, sacramento), false);
  await switched;
});

/**
 * A node with one county pinned to version A, whose configuration now asks for
 * a new plan. Every pass runs the real fleet handler.
 */
async function nodeWithNewConfig(t: TestContext, pinnedPlan = sacramento) {
  const root = await mkdtemp(join(tmpdir(), "config-change-"));
  const db = await openTestCounty(t, root);
  const list = join(root, "parcels.csv");
  await writeFile(list, "parcel\n1\n");
  const config = (generation: number) =>
    readConfig(
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root },
        counties: {
          sacramento: {
            enabled: true,
            owner: "studio",
            generation,
            state: "CA",
            hosts: ["assessor.example.gov", "permits.example.com"],
            dataGroups: sacramento.dataGroups,
            retryMs: 60000,
            sources: {
              assessor: { list },
              permits: { recent: { timeZone: "UTC" } },
              permits_current: { recent: { timeZone: "UTC" } },
            },
          },
        },
      }),
    );
  let live = config(2);
  let next = withPermits(B);
  const cli = async () => ({
    ok: true,
    report: {
      command: "prepare",
      input: {
        state: "CA",
        county: "Sacramento",
        data_groups: sacramento.dataGroups,
      },
      version: 1,
      config_commit: next.configCommit,
      sources: next.sources,
      datasets: next.datasets,
      transforms: next.transforms,
      publications: next.publications,
    },
  });
  const runtime = services(live, "http://127.0.0.1:1", async () => live, {
    root,
    resolve: async () => ({ cli, version: "1" }),
  });
  t.after(() => runtime.close());
  const fleet = (
    runtime.definitions.find((d) => d.name === "HarvestFleet") as unknown as {
      object: {
        reconcile: (ctx: unknown) => Promise<unknown>;
        pinnedPlan: (
          ctx: unknown,
          name: string,
        ) => Promise<{ plan: CountyPlan } | null>;
      };
    }
  ).object;
  const pinned = config(1).counties.sacramento as SharedInputCountyConfig;
  const state = new Map<string, unknown>([
    [
      "plan:sacramento",
      { plan: pinnedPlan, fingerprint: planFingerprint("sacramento", pinned) },
    ],
  ]);
  let now = Date.parse("2026-12-22T00:00:00Z");
  /** One pass of the fleet: what it says of the county, and what it started. */
  const pass = async () => {
    const started: { sourceId: string; plan: CountyPlan }[] = [];
    const client = (sends: boolean) => (service: { name: string }) =>
      new Proxy(
        {},
        {
          get: (_, method) => async (input: never) => {
            if (
              sends &&
              service.name === "SourceWorker" &&
              method === "advanceBatched"
            )
              started.push(input);
            return null;
          },
        },
      );
    const ctx = {
      key: "studio",
      get: async (key: string) => structuredClone(state.get(key) ?? null),
      set: (key: string, value: unknown) =>
        void state.set(key, structuredClone(value)),
      clear: (key: string) => void state.delete(key),
      stateKeys: async () => [...state.keys()],
      date: { now: async () => now },
      run: async (_name: string, work: () => unknown) => work(),
      request: () => ({ id: "inv", headers: new Map() }),
      objectClient: client(false),
      objectSendClient: client(true),
    };
    await fleet.reconcile(ctx);
    const status = state.get("status") as { counties: Record<string, string> };
    const pinned = await fleet.pinnedPlan(ctx, "sacramento");
    return {
      county: status.counties.sacramento,
      started,
      pinned: pinned?.plan.configCommit,
      plan: pinned?.plan,
    };
  };
  return {
    db,
    pass,
    tick: (ms: number) => void (now += ms),
    configure: (generation: number) => void (live = config(generation)),
    plan: (plan: CountyPlan) => void (next = plan),
  };
}

test("the fleet moves a county's work before it starts anything with the new plan", async (t) => {
  const { db, pass } = await nodeWithNewConfig(t);
  halfway(db);
  const before = workUnder(db, A);

  const { started } = await pass();

  assert.deepEqual(workUnder(db, B), before);
  assert.deepEqual(
    started.map((s) => [s.sourceId, s.plan.configCommit]),
    [
      ["assessor", B],
      ["permits", B],
      ["permits_current", B],
    ],
  );
});

const A_DAY = 86_400_001;
const versionsIn = ({ plan }: { plan?: CountyPlan }) => [
  plan?.configCommit,
  plan?.scriptsCommit,
];

/** The county of `nodeWithNewConfig`, whose rows are all under version A. */
async function settledNode(t: TestContext) {
  const node = await nodeWithNewConfig(t);
  halfway(node.db);
  addRecord(node.db, sacramento, "assessor", "6", {
    steps: { county: "blocked", tax: "rejected" },
  });
  addRecord(node.db, sacramento, "assessor", "7", { steps: { tax: "failed" } });
  node.db.update(county).set({ configCommit: A }).run();
  return node;
}

/** A new release that the supervisor may still take back, until confirmed. */
async function pendingRelease(t: TestContext) {
  const releases = await mkdtemp(join(tmpdir(), "releases-"));
  process.env.MINING_RELEASES = releases;
  t.after(() => {
    delete process.env.MINING_RELEASES;
    return rm(releases, { recursive: true });
  });
  await writeFile(join(releases, "pending"), "");
  return () => rm(join(releases, "pending"));
}

test("new scripts leave every row where it is and give failed work another try", async (t) => {
  const { db, pass, plan } = await settledNode(t);
  const before = workUnder(db, A);
  plan(under(B));

  // The release before could not go on from here after a rollback.
  const confirm = await pendingRelease(t);
  assert.match((await pass()).county!, /^switching/);
  await confirm();
  const { started, pinned } = await pass();

  const withNewScripts = { ...sacramento, scriptsCommit: B };
  assert.deepEqual(started.map(versionsIn), [
    [A, B],
    [A, B],
  ]);
  assert.equal(pinned, A);
  const after = workUnder(db, A);
  assert.deepEqual({ ...after, steps: [] }, { ...before, steps: [] });
  assert.equal(after.steps.length, before.steps.length);
  assert.deepEqual(statuses(db, A), {
    county: { 1: "completed", 2: "completed", 6: "ready", 7: "completed" },
    tax: { 1: "completed", 2: "ready", 6: "ready", 7: "failed" },
    permits: { 3: "completed" },
  });
  for (const step of after.steps)
    assert.deepEqual([step.lastError, step.nextRetryAt], [null, null]);

  // Work that still runs the old scripts is refused, also by the next change.
  assert.equal(isCurrentVersion(db, sacramento), false);
  assert.equal(isCurrentVersion(db, withNewScripts), true);
});

test("rows move after a change that was given up before it was pinned", async (t) => {
  const { pass, plan, configure } = await settledNode(t);
  const confirm = await pendingRelease(t);
  plan(under(B));
  await pass();
  configure(3);
  plan(under(C));
  await confirm();
  assert.deepEqual(versionsIn(await pass()), [C, undefined]);
});

test("the fleet starts a new source at once, and no row moves for it", async (t) => {
  const { db, pass, plan } = await settledNode(t);
  const { records: before } = workUnder(db, A);
  plan(withPermits(B));

  const { started } = await pass();

  assert.deepEqual(
    started.map((s) => [s.sourceId, ...versionsIn(s)]),
    ["assessor", "permits", "permits_current"].map((id) => [id, A, B]),
  );
  assert.deepEqual(workUnder(db, A).records, before);
  assert.deepEqual(statuses(db, A).tax[6], "ready", "was rejected");
});

test("rows move once the plan changes, and keep the version that made them", async (t) => {
  const { db, pass, plan, configure, tick } = await settledNode(t);
  plan(under(B));
  await pass();
  db.update(steps)
    .set({ status: "completed", madeCommit: B })
    .where(eq(steps.status, "ready"))
    .run();

  configure(3);
  tick(A_DAY); // Until then its sources are busy.
  plan(withPermitsAndRolls);
  const { pinned } = await pass();

  assert.equal(pinned, C);
  assert.equal(isCurrentVersion(db, withPermitsAndRolls), true);
  assert.equal(workUnder(db, A).records.length, 0);
  const made = db.select().from(steps).where(eq(steps.configCommit, C)).all();
  assert.deepEqual(
    [A, B, null].map((by) => made.filter((s) => s.madeCommit === by).length),
    [5, 3, 5],
  );
});

test("going back to the scripts of the rows' own version works as well", async (t) => {
  const { db, pass, plan, configure, tick } = await settledNode(t);
  plan(under(B));
  await pass();
  configure(3);
  tick(A_DAY);
  plan(sacramento);
  assert.deepEqual(versionsIn(await pass()), [A, undefined]);
  assert.equal(isCurrentVersion(db, sacramento), true);
  assert.equal(
    isCurrentVersion(db, { ...sacramento, scriptsCommit: B }),
    false,
  );
});

test("a switch that fails keeps the old plan, says why and is tried again", async (t) => {
  const { db, pass, tick } = await nodeWithNewConfig(t);
  halfway(db);
  db.$client.exec("ALTER TABLE publications RENAME TO gone");

  const failed = await pass();
  assert.match(failed.county, /^config error: .*publications/);
  assert.deepEqual(failed.started, []);
  assert.deepEqual((await pass()).started, []);

  db.$client.exec("ALTER TABLE gone RENAME TO publications");
  tick(60001);
  assert.equal((await pass()).started.length, 3);
  assert.equal(workUnder(db, B).records.length, 3);
});

test("a long switch does not hold up the fleet, and nothing starts before it ends", async (t) => {
  if (!threadsMayWrite())
    return t.skip("this SQLite switches on the main thread");
  const { db, pass, configure, plan } = await nodeWithNewConfig(t);
  db.$client.exec(`
    WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 15000)
    INSERT INTO records (archive_id, kind, config_commit, source_id, run_id, record_index, record_key, row, location, sha256, bytes, registered_at)
    SELECT 's-' || i, 'source', '${A}', 'assessor', 'list-1', i, 'r-' || i, '{}', 'x', 'x', 1, i FROM n`);

  // Another writer keeps the switch waiting for longer than a pass does.
  db.$client.exec("BEGIN IMMEDIATE");
  const pending = pass();
  let ticks = 0;
  const ticking = setInterval(() => ticks++, 10);
  const first = await pending;
  clearInterval(ticking);
  db.$client.exec("COMMIT");
  assert.ok(ticks > 50, "the switch held up the main thread");
  assert.equal(first.county, "switching to the new configuration");
  // The publisher and the heartbeat ask for it, and would find half of the rows.
  assert.equal(first.pinned, undefined);
  assert.deepEqual(first.started, []);

  // Its rows are under two versions now, so even the old settings may not
  // bring the old plan back: the county is planned again.
  configure(1);
  plan(under(C));
  let last = first;
  while (!last.started.length) last = await pass();
  assert.deepEqual(
    [...new Set(last.started.map((s) => s.plan.configCommit))],
    [C],
  );
  assert.equal(last.pinned, C);
  assert.equal(workUnder(db, C).records.length, 15000);
  assert.equal(workUnder(db, C).steps.length, 30000);
});

test("a county whose old progress has not been moved yet is left alone", async (t) => {
  const { db, pass } = await nodeWithNewConfig(t);
  halfway(db);
  db.update(county).set({ migratedAt: null }).run();
  const before = workUnder(db, A);
  await pass();
  assert.deepEqual(workUnder(db, A), before);
});

test("a county whose database cannot be read does not stop the fleet", async (t) => {
  const { db, pass, configure } = await nodeWithNewConfig(t);
  configure(1);
  db.$client.exec("ALTER TABLE county RENAME COLUMN config_commit TO gone");
  t.mock.method(console, "error", () => {});
  assert.ok((await pass()).county);
});

test("after the one-time migration a county takes over the work of its older versions, without a change of its plan", async (t) => {
  const active = withPermits(B);
  const { db, pass, tick, configure, plan } = await nodeWithNewConfig(
    t,
    active,
  );
  configure(1);
  plan(under(C)); // Nothing may ask for a plan now.
  // As in production: other parcels under each version, rejections in both.
  const old = ["1", "2"].map((parcel) =>
    addRecord(db, sacramento, "assessor", parcel, {
      steps: parcel === "2" ? { tax: "rejected" } : {},
    }),
  );
  const recent = ["3", "4"].map((parcel) =>
    addRecord(db, active, "assessor", parcel, {
      steps: parcel === "4" ? { tax: "rejected" } : {},
    }),
  );
  setProgress(db, sacramento, "assessor", { listDone: true });
  setProgress(db, active, "assessor", { list: "list-1", listDone: false });
  // The list of the active version asks for all four parcels again.
  for (const parcel of ["1", "2", "5"])
    addRequest(db, active, "assessor", parcel);
  const listed = outputsUnder(db, B);
  const count = db.$count(publications).sync();

  // Cut short at first: the next pass goes on.
  db.$client.exec("ALTER TABLE requests RENAME TO gone");
  assert.match((await pass()).county, /^config error: .*requests/);
  db.$client.exec("ALTER TABLE gone RENAME TO requests");
  tick(60001);
  const { started, pinned } = await pass();

  assert.equal(pinned, B);
  assert.deepEqual([...new Set(started.map((s) => s.plan.configCommit))], [B]);
  assert.equal(workUnder(db, B).records.length, 4);
  const tax = (archiveId: string) =>
    db
      .select()
      .from(steps)
      .where(and(eq(steps.archiveId, archiveId), eq(steps.transformId, "tax")))
      .get()!.status;
  assert.deepEqual(old.map(tax), ["completed", "ready"]);
  assert.deepEqual(recent.map(tax), ["completed", "rejected"]);
  assert.deepEqual(
    db
      .select()
      .from(requests)
      .all()
      .map((r) => r.recordKey),
    [sourceRecordKey({ sourceId: "assessor", row: rowOf("5") })],
  );
  const outputs = outputsUnder(db, B);
  assert.equal(outputs.length, count);
  // What the publisher has taken already stays in front.
  for (const o of listed)
    assert.ok(
      outputs.some((x) => x.workId === o.workId && x.position === o.position),
    );

  // Once is enough.
  addRecord(db, sacramento, "assessor", "9");
  await pass();
  assert.equal(workUnder(db, B).records.length, 4);
});

test("a database that cannot be read does not count as switched", () => {
  const get = () => {
    throw Error("disk I/O error");
  };
  assert.equal(neverAdopted({ migrated: () => true, get }, sacramento), true);
});
