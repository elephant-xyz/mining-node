import assert from "node:assert/strict";
import { test, type TestContext } from "node:test";
import { eq } from "drizzle-orm";
import type { CountyPlan } from "../src/county-plan.ts";
import {
  publications,
  records,
  redos,
  requests,
  sources,
  steps,
} from "../src/county-schema.ts";
import { openYears } from "../src/open-years.ts";
import { yearToDrop } from "../src/published-years.ts";
import type { SourceProgress } from "../src/source-worker.ts";
import { openMigratedCounty, tmpRoot } from "./shared-input-harness.ts";

const commit = "a".repeat(40);
const plan: CountyPlan = {
  version: 1,
  configCommit: commit,
  state: "FL",
  county: "osceola",
  scriptCounty: "osceola",
  fips: "12097",
  dataGroups: ["Mortgage", "Tax"],
  sources: {
    clerk: { mode: "list", host: "clerk.example.org" },
    roll: { mode: "bulk", host: "roll.example.org" },
  },
  datasets: {
    instruments: { sources: ["clerk"] },
    parcels: { sources: ["roll"] },
  },
  transforms: {
    mortgage: { dataset: "instruments" },
    tax: { dataset: "parcels" },
  },
  publications: { Mortgage: ["mortgage"], Tax: ["tax"] },
};
const listed: SourceProgress = {
  mode: "list",
  cursor: "2021-07-08",
  lastRecent: "2026-12-29",
};

async function county(t: TestContext) {
  const db = openMigratedCounty(t, await tmpRoot(t, "open-years-"), plan);
  const progress = (value: Partial<SourceProgress>, sourceId = "clerk") =>
    db
      .insert(sources)
      .values({ sourceId, configCommit: commit, progress: value })
      .onConflictDoUpdate({
        target: [sources.sourceId, sources.configCommit],
        set: { progress: value },
      })
      .run();
  let index = 0;
  const request = (runId: string, archiveId?: string, sourceId = "clerk") =>
    db
      .insert(requests)
      .values({
        sourceId,
        configCommit: commit,
        runId,
        recordIndex: ++index,
        recordKey: "k" + index,
        row: "{}",
        archiveId,
      })
      .run();
  const record = (
    runId: string,
    status: (typeof steps.$inferSelect)["status"],
    transformId = "mortgage",
  ) => {
    const archiveId = `s-${++index}`;
    const { dataset } = plan.transforms[transformId];
    const consumerId = `transform:${dataset}:${transformId}`;
    db.insert(records)
      .values({
        archiveId,
        kind: "source",
        configCommit: commit,
        sourceId: plan.datasets[dataset].sources[0],
        runId,
        recordKey: archiveId,
        location: archiveId,
        sha256: archiveId,
        bytes: 1,
        registeredAt: index,
      })
      .run();
    db.insert(steps)
      .values({
        archiveId,
        configCommit: commit,
        consumerId,
        kind: "transform",
        datasetId: dataset,
        transformId,
        publicationGroup: transformId === "tax" ? "Tax" : "Mortgage",
        status,
        attempts: 1,
        updatedAt: index,
      })
      .run();
    return { archiveId, consumerId };
  };
  const output = (inputArchiveId: string, position: number) =>
    db
      .insert(publications)
      .values({
        workId: "t-" + position,
        slotId: "o-" + position,
        publicationGroup: "Mortgage",
        configCommit: commit,
        listedUnder: commit,
        position,
        datasetId: "instruments",
        transformId: "mortgage",
        scriptPath: "handler.js",
        scriptSha256: "0",
        location: "x",
        sha256: "0",
        bytes: 1,
        lineage: { inputArchiveId } as never,
        owner: "studio",
        generation: 1,
        cliVersion: "1",
        recordedAt: 1,
      })
      .run();
  const open = async (
    {
      pinCursor = 0,
      activePin = commit,
      of = plan,
      group = "Mortgage",
      waiting = [] as string[],
      withRejected = true,
    } = {},
    years = ["2021", "2022", "2023", "2024", "2025", "2026"],
  ) => {
    const why = await openYears(db, of, group, {
      activePin,
      pinCursor,
      waiting,
      withRejected,
    });
    return Object.fromEntries(
      years.flatMap((y) => (why(y) ? [[y, why(y)]] : [])),
    );
  };
  return { db, progress, request, record, output, open };
}

const ends = {
  "2021": "clerk is listed back to 2021-07-08",
  "2026": "clerk is listed up to 2026-12-29",
};

test("a year is open until its days are listed and its records are through", async (t) => {
  const c = await county(t);
  c.progress(listed);
  c.record("2023-01-02-backfill-1", "completed");
  c.record("2023-01-02-backfill-1", "skipped");
  // Only new scripts can change what was rejected.
  c.record("2024-01-02-backfill-1", "rejected");
  c.record("2025-01-02-backfill-1", "rejected", "tax");
  assert.deepEqual(await c.open(), ends);
  assert.deepEqual(await c.open({ withRejected: false }), {
    ...ends,
    "2024": "records were rejected",
  });

  const day = { run: "", due: 1, attempt: 3 };
  c.progress({ ...listed, retries: [{ ...day, date: "2022-05-10" }] });
  const again = "days of clerk have to be listed again";
  assert.deepEqual(await c.open(), { ...ends, "2022": again });
  // Such a day is still wanted once `through` is lowered.
  c.progress({ ...listed, parked: [{ ...day, date: "2022-05-10" }] });
  assert.deepEqual(await c.open(), { ...ends, "2022": again });
  c.progress(listed);

  c.request("2022-05-09-backfill-1");
  assert.deepEqual(await c.open(), {
    ...ends,
    "2022": "records have to be downloaded",
  });
  // One that was given up holds a year open only like a rejected one does.
  c.db.update(requests).set({ gaveUpAt: 1 }).run();
  assert.deepEqual(await c.open(), ends);
  assert.equal(
    (await c.open({ withRejected: false }))["2022"],
    "records have to be downloaded",
  );
  c.db.delete(requests).run();

  for (const status of [
    "pending",
    "ready",
    "running",
    "failed",
    "blocked",
  ] as const) {
    const { archiveId } = c.record("2025-03-04-recent-2025-03-05", status);
    assert.deepEqual(
      await c.open(),
      { ...ends, "2025": "records have to be transformed" },
      status,
    );
    c.db.delete(steps).where(eq(steps.archiveId, archiveId)).run();
  }

  const redo = c.record("2024-02-02-backfill-1", "completed");
  c.db
    .insert(redos)
    .values({ ...redo, status: "ready", updatedAt: 1 })
    .run();
  assert.deepEqual(await c.open(), {
    ...ends,
    "2024": "records have to be made again",
  });
  c.db.update(redos).set({ status: "rejected" }).run();
  // To download this record again, its request does not name the day.
  c.request("catch-up", redo.archiveId);
  assert.deepEqual(await c.open(), {
    ...ends,
    "2024": "records have to be downloaded",
  });
  c.db.delete(requests).run();

  c.output(redo.archiveId, 0);
  assert.deepEqual(await c.open(), {
    ...ends,
    "2024": "outputs are not in the CAR yet",
  });
  assert.deepEqual(await c.open({ pinCursor: 1 }), ends);
});

test("what the publisher took but not yet published keeps only its own year open", async (t) => {
  const c = await county(t);
  c.progress(listed);
  const [a, b] = ["2023-09-08-backfill-1", "2025-03-04-recent-2025-03-05"].map(
    (run) => c.record(run, "completed").archiveId,
  );
  const why = "outputs are not in the CAR yet";
  assert.deepEqual(await c.open({ waiting: [a] }), { ...ends, "2023": why });
  assert.deepEqual(await c.open({ waiting: [a, b, b] }), {
    ...ends,
    "2023": why,
    "2025": why,
  });
  // An adopted record, or one whose input is gone, can be of any year.
  for (const unknown of ["", "s-gone"])
    assert.deepEqual(
      await c.open({ waiting: [a, unknown] }, ["2022", "2024"]),
      {
        "2022": why,
        "2024": why,
      },
    );
});

test("another group's work does not keep a year open", async (t) => {
  const c = await county(t);
  c.progress(listed);
  c.record("2023-01-02-backfill-1", "ready", "tax");
  c.request("2023-01-02-backfill-1", undefined, "roll");
  assert.deepEqual(await c.open(), ends);
});

test("all years are open if it is not known what waits", async (t) => {
  const c = await county(t);
  const all = (why: string) => ({ "1990": why, "2023": why });
  const years = ["1990", "2023"];
  assert.deepEqual(await c.open({}, years), all("clerk has not begun"));
  c.progress({ mode: "list", lastRecent: "2026-12-29" });
  assert.deepEqual(await c.open({}, years), {});

  const change = all("the configuration changes");
  assert.deepEqual(await c.open({ activePin: "b".repeat(40) }, years), change);
  assert.deepEqual(
    await c.open({ group: "Other" }, years),
    all("its sources are not known"),
  );
  c.progress({ ...listed, relisting: true });
  assert.deepEqual(await c.open({}, years), all("clerk is listed once more"));

  c.progress({ mode: "list", lastRecent: "2026-12-29" });
  c.record("legacy-migrated", "ready");
  assert.deepEqual(
    await c.open({}, years),
    all("records have to be transformed"),
  );

  c.progress({ mode: "bulk" }, "roll");
  assert.deepEqual(
    await c.open({ group: "Tax" }, years),
    all("roll is not listed yet"),
  );
  c.progress({ mode: "bulk", bulkDone: true }, "roll");
  assert.deepEqual(await c.open({ group: "Tax" }, years), {});
});

test("a year is over 60 days after its end", () => {
  const years = ["2025", "2026"].map((year) => ({
    year,
    root: "bagu" + year,
    records: 1,
    since: 0,
  }));
  const at = (time: string) => yearToDrop(years, Date.parse(time))?.year;
  assert.equal(at("2026-12-31T23:59:00Z"), undefined);
  assert.equal(at("2027-01-01T00:05:00Z"), undefined);
  assert.equal(at("2027-03-01T23:59:59Z"), undefined);
  assert.equal(at("2027-03-02T00:00:00Z"), "2026");
  assert.equal(
    yearToDrop(years, Date.parse("2027-04-01"), () => true),
    undefined,
  );
});
