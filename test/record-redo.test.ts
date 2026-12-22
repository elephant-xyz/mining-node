import assert from "node:assert/strict";
import { readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { and, eq, inArray, sql } from "drizzle-orm";
import { CATCH_UP_RUN, storeCatchUp, updateCatchUp } from "../src/catch-up.ts";
import { adoptConfig } from "../src/config-change.ts";
import { openCountyDb } from "../src/county-db.ts";
import {
  county,
  records,
  redos,
  requests,
  steps,
} from "../src/county-schema.ts";
import {
  assembledArchiveKey,
  assembledArtifactKey,
  sourceArchiveKey,
  sourceArtifactKey,
  sourceRecordKey,
  transformConsumerId,
  transformOutputKey,
} from "../src/input-state.ts";
import type { Cli } from "../src/mortgage-publish.ts";
import {
  dueRedos,
  openRedo,
  storeRedo,
  type RedoPreview,
  type RedoResult,
  type RedoStatus,
  type RedoStopResult,
} from "../src/record-redo.ts";
import {
  COMMIT_A,
  COMMIT_B,
  COMMIT_C,
  advanceSource,
  handleFakeFetch,
  hillsboroughConfig,
  hillsboroughPlan,
  pinalConfig,
  pinalPlan,
  planReport,
  setupSharedNode,
  tmpRoot,
  type HarnessHooks,
} from "./shared-input-harness.ts";

type Step = typeof steps.$inferInsert;
type Parcel = {
  /** Its ZIP was cleaned up, as happens once every reader is done. */
  cleaned?: boolean;
  row?: string | null;
  /** The config version it was listed under when the county moved on. */
  commit?: string;
  runId?: string;
  registeredAt?: number;
  /** Overrides per transform. All others completed under `commit`. */
  steps?: Record<string, Partial<Step>>;
};

/** A county whose finished parcels were made under A and that now runs B. */
async function countyOnB(
  t: TestContext,
  {
    plan = pinalPlan(COMMIT_B),
    hooks = {} as HarnessHooks,
    missing = [] as string[],
  } = {},
) {
  const joined = plan.fips === "12057";
  const root = await tmpRoot(t, "record-redo-");
  const active = { plan };
  const site = { fetched: [] as string[], broken: false };
  const cli: Cli = async (args) => {
    if (args.includes("--plan"))
      return { ok: true as const, report: planReport(active.plan) };
    assert.equal(args[1], "fetch", "unexpected CLI call " + args.join(" "));
    if (site.broken) return { ok: false, report: { error: "HTTP 500" } };
    return handleFakeFetch(args, (row) => {
      site.fetched.push(row);
      return `${row} from download ${site.fetched.length}`;
    });
  };
  const listPath = join(root, "parcels.csv");
  await writeFile(
    listPath,
    ["parcel_id", ...(missing.length ? missing : ["done"]), ""].join("\n"),
  );
  const { h, c, cfg, runtime } = await setupSharedNode(
    root,
    joined ? "hillsborough" : "pinal",
    joined
      ? hillsboroughConfig(join(root, "a.csv"), join(root, "p.csv"))
      : pinalConfig(listPath),
    cli,
    hooks,
  );
  t.after(() => runtime.close());
  const db = openCountyDb(root, plan.fips);
  t.after(() => db.$client.close());
  const { fips } = plan;
  await h.invoke("HarvestFleet", "studio", "reconcile");
  if (!missing.length && !joined) {
    // The source is through its list, and the tests bring their own parcels.
    await advanceSource(h, c, plan, "assessor");
    for (const table of [records, steps]) db.delete(table).run();
    site.fetched.length = 0;
  }
  const countyName = joined ? "hillsborough" : "pinal";
  const body = (extra: Record<string, unknown>) => ({
    requestId: "op-1",
    county: countyName,
    owner: "studio",
    generation: 1,
    configCommit: active.plan.configCommit,
    ...extra,
  });
  let index = 0;
  const parcel = (name: string, p: Parcel = {}) => {
    const commit = p.commit ?? COMMIT_A;
    const key = {
      fips,
      configCommit: commit,
      sourceId: "assessor",
      runId: p.runId ?? "run-1",
      recordIndex: ++index,
    };
    const archiveId = sourceArchiveKey(key);
    db.insert(records)
      .values({
        ...key,
        archiveId,
        kind: "source",
        configCommit: plan.configCommit,
        recordKey: recordKey(name),
        row: p.row === undefined ? name : p.row,
        location: sourceArtifactKey(key),
        sha256: "0".repeat(64),
        bytes: 1,
        registeredAt: p.registeredAt ?? index,
        cleanupPhase: p.cleaned ? "deleted" : null,
      })
      .run();
    const readers = Object.entries(plan.transforms).filter(
      ([, { dataset }]) => !plan.datasets[dataset].assemble,
    );
    for (const [transformId, { dataset }] of readers)
      db.insert(steps)
        .values({
          archiveId,
          configCommit: plan.configCommit,
          consumerId: transformConsumerId(dataset, transformId),
          kind: "transform",
          datasetId: dataset,
          transformId,
          status: "completed",
          attempts: 1,
          updatedAt: 1,
          madeCommit: commit,
          ...p.steps?.[transformId],
        })
        .run();
    return archiveId;
  };
  const ask = <T>(handler: string, extra: Record<string, unknown>) =>
    h.invoke<T>("RecordRedo", fips, handler, body(extra));
  /** Plays the feeder: ends every redo that is due with the same result. */
  const run = (result: Partial<Step>, now = 100) => {
    const due = dueRedos(
      db,
      active.plan,
      Object.entries(active.plan.transforms).map(([id, { dataset }]) =>
        transformConsumerId(dataset, id),
      ),
      now,
    );
    for (const { archiveId, consumerId } of due)
      db.transaction((tx) => {
        const redo = openRedo(tx, archiveId, consumerId);
        if (redo) storeRedo(tx, redo, { ...result, updatedAt: now });
      });
    return due.map((d) => `${nameOf(d.archiveId)}:${d.consumerId}`).sort();
  };
  const nameOf = (id: string) =>
    db.select().from(records).where(eq(records.archiveId, id)).get()!.row;
  return {
    root,
    db,
    h,
    cfg,
    active,
    parcel,
    run,
    preview: (extra: Record<string, unknown>) =>
      ask<RedoPreview>("preview", extra),
    start: (extra: Record<string, unknown>) => ask<RedoResult>("start", extra),
    stop: (extra: Record<string, unknown>) =>
      ask<RedoStopResult>("stop", extra),
    status: () => h.invoke<RedoStatus>("RecordRedo", fips, "status"),
    step: (archiveId: string, transformId: string) =>
      db
        .select()
        .from(steps)
        .where(
          and(
            eq(steps.archiveId, archiveId),
            eq(steps.transformId, transformId),
          ),
        )
        .get()!,
    record: (archiveId: string) =>
      db.select().from(records).where(eq(records.archiveId, archiveId)).get()!,
    site,
    /** Runs the source worker, once the feeder deleted the old ZIPs. */
    download: async () => {
      const deleting = eq(records.cleanupPhase, "deleting");
      db.update(records).set({ cleanupPhase: "deleted" }).where(deleting).run();
      const before = site.fetched.length;
      await advanceSource(h, c, active.plan, "assessor");
      return site.fetched.slice(before);
    },
    contents: () =>
      [county, records, steps, redos, requests].map((table) =>
        db.select().from(table).all(),
      ),
  };
}

const recordKey = (name: string) =>
  sourceRecordKey({ sourceId: "assessor", row: name });
const rejectsWith = (code: number, message: RegExp) => (e: unknown) => {
  const error = e as { code?: number; message: string };
  assert.match(error.message, message);
  assert.equal(error.code, code);
  return true;
};
const TAX = "transform:parcel_detail:tax";
const done = { status: "completed", completedAt: 100 } as const;

test("the preview changes nothing and its numbers match what the redo queues", async (t) => {
  const n = await countyOnB(t);
  n.parcel("with zip", { steps: { sales_history: { status: "rejected" } } });
  n.parcel("cleaned", { cleaned: true });
  n.parcel("skipped", { cleaned: true, steps: { tax: { status: "skipped" } } });
  n.parcel("current", { steps: { tax: { madeCommit: null } } });
  n.parcel("made with B", { steps: { tax: { madeCommit: COMMIT_B } } });
  n.parcel("open", { steps: { tax: { status: "ready", madeCommit: null } } });
  n.parcel("no row", { cleaned: true, row: null });
  const before = n.contents();

  const preview = await n.preview({ transform: "tax" });
  assert.deepEqual(preview, {
    records: 3,
    downloads: 2,
    withoutInput: 1,
    unfinished: 0,
  });
  assert.deepEqual(n.contents(), before);

  const started = await n.start({ transform: "tax" });
  assert.deepEqual(started, {
    ...preview,
    requestId: "op-1",
    duplicate: false,
  });
  const status = await n.status();
  assert.equal(status.remaining, preview.records);
  assert.deepEqual(status.transforms, { [TAX]: { ready: 1, pending: 2 } });
  assert.equal(n.db.$count(requests).sync(), preview.downloads);
});

test("a transform redo runs only that transform and downloads only a missing ZIP, once", async (t) => {
  const n = await countyOnB(t);
  const kept = n.parcel("kept", {
    steps: { sales_history: { status: "rejected" } },
  });
  const cleaned = n.parcel("cleaned", { cleaned: true });
  await n.start({ transform: "tax" });

  assert.deepEqual(n.run(done), ["kept:" + TAX]);
  const [request, ...others] = n.db.select().from(requests).all();
  assert.deepEqual(others, []);
  assert.equal(request.archiveId, cleaned);
  assert.equal(request.runId, CATCH_UP_RUN);
  assert.deepEqual(await n.download(), ["cleaned"]);
  assert.deepEqual(n.run(done), ["cleaned:" + TAX]);

  assert.equal(n.db.$count(records).sync(), 2);
  assert.equal(n.record(cleaned).fetchedCommit, COMMIT_B);
  assert.equal(n.record(kept).fetchedCommit, null);
  for (const id of [kept, cleaned]) {
    assert.equal(n.step(id, "tax").madeCommit, null);
    assert.equal(n.step(id, "county").madeCommit, COMMIT_A);
    assert.equal(n.step(id, "county").updatedAt, 1);
  }
  assert.equal((await n.status()).remaining, 0);
  assert.equal((await n.preview({ transform: "tax" })).records, 0);
});

test("a source redo downloads finished records again and then runs all their readers", async (t) => {
  const n = await countyOnB(t);
  const cleaned = n.parcel("cleaned", { cleaned: true });
  const rejected = n.parcel("rejected", {
    steps: { tax: { status: "rejected", madeCommit: null } },
  });
  const busy = n.parcel("busy", {
    steps: { tax: { status: "ready", madeCommit: null } },
  });
  n.parcel("downloaded with B", { commit: COMMIT_B });

  const preview = await n.preview({ source: "assessor" });
  assert.deepEqual(preview, {
    records: 1,
    downloads: 1,
    withoutInput: 0,
    unfinished: 2,
  });
  await n.start({ source: "assessor" });
  // These still need the ZIP they have.
  for (const id of [rejected, busy])
    assert.equal(n.record(id).cleanupPhase, null);
  assert.deepEqual(n.run(done), []);

  assert.deepEqual(await n.download(), ["cleaned"]);
  assert.equal(n.run(done).length, 3);
  assert.equal(n.record(cleaned).fetchedCommit, COMMIT_B);
  assert.equal((await n.preview({ source: "assessor" })).records, 0);
});

test("a result made from the old download does not end a source redo", async (t) => {
  const n = await countyOnB(t);
  const id = n.parcel("one");
  await n.start({ transform: "tax" });
  const { runs } = n.record(id);
  // The transform is running when the operator asks for new downloads.
  await n.start({ source: "assessor", requestId: "op-2" });
  n.db.transaction((tx) => assert.equal(openRedo(tx, id, TAX), undefined));
  await n.download();
  // A workflow only stores results for the run it was started with.
  assert.equal(n.record(id).runs, runs + 1);
  assert.equal((await n.status()).remaining, 3);
});

test("parcels that were never fetched go before the downloads of a redo", async (t) => {
  const n = await countyOnB(t, { missing: ["missing 1", "missing 2"] });
  const id = n.parcel("cleaned", { cleaned: true });
  await n.start({ transform: "tax" });
  const row = (parcel: string) => JSON.stringify({ parcel_id: parcel });
  const fetched = await n.download();
  assert.deepEqual(fetched.slice(0, 2).sort(), [
    row("missing 1"),
    row("missing 2"),
  ]);
  assert.deepEqual(fetched.slice(2), ["cleaned"]);
  // The new ZIP is in the old one's place, in the same record.
  assert.equal(
    await readFile(join(n.root, n.record(id).location), "utf8"),
    "cleaned from download 3",
  );
  assert.equal(n.db.$count(records).sync(), 3);
});

test("a redo whose download fails keeps the old output, says why and tries again later", async (t) => {
  const n = await countyOnB(t);
  const id = n.parcel("one", { cleaned: true });
  const before = n.step(id, "tax");
  await n.start({ transform: "tax" });
  n.site.broken = true;
  assert.deepEqual(await n.download(), []);
  const { remaining, problems } = await n.status();
  assert.equal(remaining, 1);
  assert.equal(problems.length, 1);
  assert.equal(problems[0].status, "pending");
  assert.equal(problems[0].recordKey, recordKey("one"));
  assert.match(problems[0].lastError ?? "", /HTTP 500/);
  assert.deepEqual(n.step(id, "tax"), before);

  n.site.broken = false;
  assert.deepEqual(await n.download(), [], "waits for its next try");
  n.h.advanceClock(86_400_000);
  assert.deepEqual(await n.download(), ["one"]);
  assert.deepEqual((await n.status()).problems, []);
  assert.deepEqual(n.run(done), ["one:" + TAX]);
});

test("a source redo replaces every earlier redo of its records", async (t) => {
  const n = await countyOnB(t);
  const id = n.parcel("one");
  // Left from a transform that the plan no longer has: it will never run.
  const consumerId = "transform:parcel_detail:gone";
  n.db
    .insert(redos)
    .values({ archiveId: id, consumerId, status: "ready", updatedAt: 1 })
    .run();
  await n.start({ source: "assessor" });
  // The old ZIP must be gone before the new one takes its place.
  assert.equal(n.record(id).cleanupPhase, "deleting");
  assert.deepEqual(await n.download(), ["one"]);
  assert.equal((await n.status()).remaining, 3);
});

test("a list of record keys limits the redo, and an unknown key is refused", async (t) => {
  const n = await countyOnB(t);
  n.parcel("one", { cleaned: true });
  n.parcel("two", { cleaned: true });
  const some = { transform: "tax", recordKeys: [recordKey("two")] };
  assert.equal((await n.preview(some)).records, 1);
  await n.start(some);
  assert.deepEqual(await n.download(), ["two"]);
  const wrong = { transform: "tax", recordKeys: [recordKey("three")] };
  for (const ask of [n.preview, n.start])
    await assert.rejects(
      ask({ ...wrong, requestId: "op-2" }),
      rejectsWith(404, /Unknown record keys/),
    );
  await assert.rejects(
    n.stop({ ...some, requestId: "op-3" }),
    rejectsWith(400, /covers the whole transform/),
  );
});

test("a redo that fails, is rejected or skipped leaves the finished step alone and says why", async (t) => {
  const n = await countyOnB(t);
  const ids = ["failed", "rejected", "skipped"].map((name) => n.parcel(name));
  const before = ids.map((id) => n.step(id, "tax"));
  await n.start({ transform: "tax" });
  const results: Record<string, Partial<Step>> = {
    failed: { status: "failed", lastError: "crash", nextRetryAt: 500 },
    rejected: { status: "rejected", reason: "VALIDATION_FAILED" },
    skipped: { status: "skipped", reason: "NO_TAX", completedAt: 100 },
  };
  for (const [i, result] of Object.values(results).entries())
    n.db.transaction((tx) => storeRedo(tx, openRedo(tx, ids[i], TAX)!, result));

  assert.deepEqual(
    ids.map((id) => n.step(id, "tax")),
    before,
  );
  const { remaining, problems } = await n.status();
  assert.equal(remaining, 1);
  assert.deepEqual(
    problems
      .map((p) => [p.status, p.reason, p.lastError, p.recordKey])
      .sort((a, b) => (a[0]! < b[0]! ? -1 : 1)),
    [
      ["failed", null, "crash", recordKey("failed")],
      ["rejected", "VALIDATION_FAILED", null, recordKey("rejected")],
      ["skipped", "NO_TAX", null, recordKey("skipped")],
    ],
  );
  assert.deepEqual(n.run(done, 499), []);
  assert.deepEqual(n.run(done, 500), ["failed:" + TAX]);

  // Asked for again, the two that did not work get another try.
  const again = await n.start({ transform: "tax", requestId: "op-2" });
  assert.equal(again.records, 2);
  assert.equal(n.run(done).length, 2);
});

test("a skipped record that is skipped again counts as redone", async (t) => {
  const n = await countyOnB(t);
  const id = n.parcel("skipped", {
    steps: { tax: { status: "skipped", reason: "OLD" } },
  });
  await n.start({ transform: "tax" });
  n.run({ status: "skipped", reason: "NEW", completedAt: 100 });
  assert.equal(n.step(id, "tax").reason, "NEW");
  assert.equal(n.db.$count(redos).sync(), 0);
  assert.equal((await n.preview({ transform: "tax" })).records, 0);
});

test("a blocked redo holds up only the redos of its transform until it is started again", async (t) => {
  const n = await countyOnB(t);
  n.parcel("one");
  n.parcel("two");
  await n.start({ transform: "tax" });
  await n.start({ transform: "county", requestId: "op-2" });
  const due = (options: Parameters<typeof dueRedos>[4]) =>
    dueRedos(n.db, n.active.plan, [TAX], 100, options);
  const [first, ...more] = due({ limit: 1 });
  assert.deepEqual(more, []);
  assert.deepEqual(due({ archiveId: first.archiveId }), [first]);
  assert.equal(due({ running: [first.archiveId] }).length, 1);
  n.db.transaction((tx) =>
    storeRedo(tx, openRedo(tx, first.archiveId, TAX)!, {
      status: "blocked",
      reason: "INCOMPATIBLE_HANDLER",
    }),
  );
  assert.deepEqual(n.run(done), [
    "one:transform:parcel_detail:county",
    "two:transform:parcel_detail:county",
  ]);
  assert.equal((await n.status()).remaining, 2);
  await n.start({ transform: "tax", requestId: "op-3" });
  assert.equal(n.run(done).length, 2);
});

test("only the newest answer to the same row is redone, also when it arrives meanwhile", async (t) => {
  const n = await countyOnB(t);
  n.parcel("twice", { cleaned: true });
  const newer = n.parcel("twice", { cleaned: true, runId: "run-2" });
  const old = n.parcel("later");
  assert.equal((await n.start({ transform: "tax" })).records, 2);
  assert.deepEqual(
    n.db
      .select({ id: requests.archiveId })
      .from(requests)
      .all()
      .map(({ id }) => id),
    [newer],
  );
  n.parcel("later", { runId: "run-3", commit: COMMIT_B });
  n.run(done);
  assert.equal(n.step(old, "tax").madeCommit, COMMIT_A);
  assert.equal((await n.status()).remaining, 1);
});

test("the same requestId twice does nothing the second time", async (t) => {
  const n = await countyOnB(t);
  n.parcel("one");
  const first = await n.start({ transform: "tax" });
  n.run({ status: "rejected", reason: "BAD" });
  const before = n.contents();
  assert.deepEqual(await n.start({ transform: "tax" }), {
    ...first,
    duplicate: true,
  });
  assert.deepEqual(n.contents(), before);
  await assert.rejects(
    n.start({ transform: "county" }),
    rejectsWith(409, /Conflicting reuse/),
  );
  await assert.rejects(
    n.stop({ transform: "tax" }),
    rejectsWith(409, /Conflicting reuse/),
  );
});

test("a request that does not fit the live assignment is refused and changes nothing", async (t) => {
  const n = await countyOnB(t);
  n.parcel("one");
  const before = n.contents();
  const tax = { transform: "tax" };
  const cases: [Record<string, unknown>, number, RegExp][] = [
    [{ ...tax, owner: "other" }, 403, /owner mismatch/],
    [{ ...tax, generation: 2 }, 403, /generation mismatch/],
    [{ ...tax, configCommit: COMMIT_A }, 409, /active config version/],
    [{ ...tax, county: "nowhere" }, 409, /Active plan missing/],
    [{ transform: "nope" }, 404, /Transform nope is not/],
    [{ source: "nope" }, 404, /Source nope is not/],
    [{ ...tax, source: "assessor" }, 400, /either a transform or a source/],
    [{}, 400, /either a transform or a source/],
    [{ ...tax, all: true }, 400, /Unrecognized key/],
  ];
  for (const [extra, code, message] of cases)
    for (const ask of [n.preview, n.start, n.stop])
      await assert.rejects(ask(extra), rejectsWith(code, message));
  n.cfg.counties.pinal.enabled = false;
  await assert.rejects(n.start(tax), rejectsWith(403, /not active|disabled/));
  assert.deepEqual(n.contents(), before);
});

test("a county that still has to be moved to its database is refused", async (t) => {
  const n = await countyOnB(t);
  // Another county: pinal's marker is already cached as set.
  await assert.rejects(
    n.h.invoke("RecordRedo", "12057", "start", {
      requestId: "op-1",
      county: "pinal",
      owner: "studio",
      generation: 1,
      configCommit: COMMIT_B,
      transform: "tax",
    }),
    rejectsWith(503, /has not been moved/),
  );
  assert.equal(await n.h.invoke("RecordRedo", "12057", "status"), null);
});

test("stopping halfway keeps the new outputs, the old ones and the reasons, and lets go of the ZIPs", async (t) => {
  const n = await countyOnB(t);
  const redone = n.parcel("redone");
  n.run(done);
  await n.start({ transform: "tax" });
  n.run(done);
  const waiting = n.parcel("waiting", { cleaned: true });
  const downloaded = n.parcel("downloaded", { cleaned: true });
  await n.start({ transform: "tax", requestId: "op-2" });
  n.db.transaction((tx) => {
    const { location } = n.record(downloaded);
    const zip = { kind: "storage" as const, location, sha256: "2", bytes: 2 };
    storeCatchUp(tx, downloaded, zip, 50);
  });
  const old = [waiting, downloaded].map((id) => n.step(id, "tax"));

  const stopped = await n.stop({ transform: "tax", requestId: "op-3" });
  assert.equal(stopped.stopped, 2);
  assert.equal((await n.status()).remaining, 0);
  assert.equal(n.db.$count(requests).sync(), 0);
  assert.equal(n.step(redone, "tax").madeCommit, null);
  assert.deepEqual(
    [waiting, downloaded].map((id) => n.step(id, "tax")),
    old,
  );
  // Nobody reads this ZIP any more, so it is cleaned up like any other.
  assert.equal(n.record(downloaded).cleanupPhase, "deleting");
  // A result that comes in after the stop has nowhere to go.
  n.db.transaction((tx) =>
    assert.equal(openRedo(tx, downloaded, TAX), undefined),
  );
});

test("a crash halfway through the start is made good by running it again", async (t) => {
  let crash = true;
  const n = await countyOnB(t, {
    hooks: {
      afterRun: (service, _key, name) => {
        if (service !== "RecordRedo" || name !== "start" || !crash) return;
        crash = false;
        throw Error("crash");
      },
    },
  });
  n.parcel("one");
  const two = n.parcel("two");
  await assert.rejects(n.start({ transform: "tax" }), /crash/);
  // The first try got as far as one record, which was even redone since.
  n.db.delete(redos).where(eq(redos.archiveId, two)).run();
  n.run(done);

  assert.equal((await n.start({ transform: "tax" })).records, 1);
  assert.deepEqual(n.run(done), ["two:" + TAX]);
  assert.equal((await n.preview({ transform: "tax" })).records, 0);
});

test("a config change halfway: what is left runs with the new version, what is redone stays", async (t) => {
  const n = await countyOnB(t);
  const redone = n.parcel("redone");
  await n.start({ transform: "tax" });
  n.run(done);
  n.parcel("left", { cleaned: true });
  await n.start({ transform: "tax", requestId: "op-2" });
  const open = n.parcel("open", {
    steps: { tax: { status: "ready", madeCommit: null } },
  });

  n.active.plan = pinalPlan(COMMIT_C);
  await adoptConfig(n.db, n.active.plan, pinalPlan(COMMIT_B));

  assert.deepEqual(await n.download(), ["left"]);
  // A late call that still carries the old plan finds nothing to do.
  assert.deepEqual(dueRedos(n.db, pinalPlan(COMMIT_B), [TAX], 100), []);
  assert.deepEqual(n.run(done), ["left:" + TAX]);
  assert.equal(n.step(redone, "tax").madeCommit, COMMIT_B);
  assert.equal(n.step(redone, "county").madeCommit, COMMIT_A);
  assert.equal(n.step(open, "tax").madeCommit, null);
});

test("a start while the county switches to another config version says so", async (t) => {
  const n = await countyOnB(t);
  n.parcel("one");
  // The switch begins while the redo is being queued.
  n.db.run(sql`CREATE TRIGGER switching AFTER INSERT ON redos
    BEGIN UPDATE county SET config_commit = ${sql.raw(`'${COMMIT_C}'`)}; END`);
  const isRefused = rejectsWith(409, /switching to another config version/);
  await assert.rejects(n.start({ transform: "tax" }), isRefused);

  n.db.delete(redos).run();
  n.db.update(county).set({ configCommit: COMMIT_C }).run();
  for (const ask of [n.preview, n.start, n.stop])
    await assert.rejects(
      ask({ transform: "tax", requestId: "op-2" }),
      isRefused,
    );
  assert.equal(n.db.$count(redos).sync(), 0);
});

test("a joined dataset's transform can be redone while its input is there, the join cannot", async (t) => {
  const n = await countyOnB(t, { plan: hillsboroughPlan(COMMIT_B) });
  const datasetId = "parcel_enriched";
  for (const [i, cleanupPhase] of [null, "deleted" as const].entries()) {
    const key = {
      fips: "12057",
      configCommit: COMMIT_A,
      datasetId,
      runId: "join-1",
      recordKey: "parcel-" + i,
    };
    const archiveId = assembledArchiveKey(key);
    n.db
      .insert(records)
      .values({
        ...key,
        archiveId,
        kind: "assembled",
        configCommit: COMMIT_B,
        location: assembledArtifactKey(key),
        sha256: "0",
        bytes: 1,
        registeredAt: 1,
        cleanupPhase,
      })
      .run();
    n.db
      .insert(steps)
      .values({
        archiveId,
        configCommit: COMMIT_B,
        consumerId: transformConsumerId(datasetId, "enriched_tax"),
        kind: "transform",
        datasetId,
        transformId: "enriched_tax",
        status: "completed",
        attempts: 1,
        updatedAt: 1,
        madeCommit: COMMIT_A,
      })
      .run();
  }
  const started = await n.start({ transform: "enriched_tax" });
  assert.equal(started.records, 1);
  assert.equal(started.withoutInput, 1);
  assert.equal(n.run(done).length, 1);
  await assert.rejects(
    n.start({ source: "permits", requestId: "op-2" }),
    rejectsWith(409, /joins cannot be redone/),
  );
});

test("the output of a downloaded-again input gets a place of its own, all others keep theirs", () => {
  const output = {
    fips: "04021",
    configCommit: COMMIT_B,
    datasetId: "parcel_detail",
    transformId: "tax",
    publicationGroup: "Tax",
    inputArchiveId: "s-" + "0".repeat(64),
  };
  assert.equal(
    transformOutputKey(output),
    "t-eb3d756a9b44f2be3365aeb44d77279be1760db681a8ce3792bda5e38e3a38e8",
  );
  // Even two downloads under one version can differ.
  const refetched = ["1", "2"].map((digit) =>
    transformOutputKey({ ...output, refetchedSha256: digit.repeat(64) }),
  );
  assert.equal(new Set([transformOutputKey(output), ...refetched]).size, 3);
});

test("nothing is redone unless an operator asks", async (t) => {
  const n = await countyOnB(t);
  const ids = [n.parcel("one"), n.parcel("two", { cleaned: true })];
  n.db.transaction((tx) => updateCatchUp(tx, COMMIT_B, ids));
  await n.h.invoke("HarvestFleet", "studio", "reconcile");
  await n.preview({ transform: "tax" });
  assert.deepEqual(n.run(done), []);
  assert.equal(n.db.$count(redos).sync(), 0);
  assert.equal(n.db.$count(requests).sync(), 0);
  assert.equal(
    n.db.$count(steps, inArray(steps.status, ["completed"])).sync(),
    6,
  );
});
