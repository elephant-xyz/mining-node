import assert from "node:assert/strict";
import { existsSync, mkdirSync, rmSync, writeFileSync } from "node:fs";
import { readFile, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { test, type TestContext } from "node:test";
import { and, eq, inArray, sql } from "drizzle-orm";
import { updateCatchUp } from "../src/catch-up.ts";
import { adoptConfig } from "../src/config-change.ts";
import {
  county,
  publications,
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
import type { CountyPlan } from "../src/county-plan.ts";
import type { Cli } from "../src/mortgage-publish.ts";
import type { TransformNonProducingOutcome } from "../src/dataset-dispatch.ts";
import type {
  RedoPreview,
  RedoResult,
  RedoStatus,
  RedoStopResult,
} from "../src/record-redo.ts";
import {
  COMMIT_A,
  COMMIT_B,
  COMMIT_C,
  advanceSource,
  cliFlag,
  fakeTransformOutcomeReport,
  fakeTransformReport,
  handleFakeFetch,
  hillsboroughConfig,
  hillsboroughPlan,
  openMigratedCounty,
  pinalConfig,
  pinalPlan,
  planReport,
  setupSharedNode,
  sha256,
  tmpRoot,
  validateOk,
  type HarnessHooks,
  writeOwner,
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
  const site = { fetched: [] as string[], broken: new Set<string>() };
  /** Something that happens while the next download or transform runs. */
  const during: { fetch?: () => unknown; transform?: () => unknown } = {};
  const happen = async (what: keyof typeof during) => {
    const event = during[what];
    delete during[what];
    await event?.();
  };
  const calls: string[] = [];
  /** What the transforms answer instead of an output. */
  const answers = new Map<
    string,
    readonly [TransformNonProducingOutcome, string]
  >();
  const cli: Cli = async (args, _timeout, env) => {
    if (args.includes("--plan"))
      return { ok: true, report: planReport(active.plan) };
    if (args[1] === "fetch") {
      await happen("fetch");
      if (site.broken.has(await readFile(cliFlag(args, "--input"), "utf8")))
        return { ok: false, report: { error: "HTTP 500" } };
      return handleFakeFetch(args, (row) => {
        site.fetched.push(row);
        return `${row} from download ${site.fetched.length}`;
      });
    }
    if (args[0] === "validate") return validateOk();
    assert.equal(args[0], "transform", "unexpected CLI call " + args.join(" "));
    const transform = cliFlag(args, "--transform");
    const inputZip = cliFlag(args, "--input-zip");
    const zip = await readFile(inputZip, "utf8");
    const call = `${zip}: ${transform}`;
    calls.push(call);
    await happen("transform");
    const script = {
      transform,
      dataset: plan.transforms[transform].dataset,
      dataGroup: Object.keys(plan.publications).find((group) =>
        plan.publications[group].includes(transform),
      )!,
      state: plan.state,
      county: plan.scriptCounty,
      commit: env?.ELEPHANT_CLI_CONFIGURATIONS_REF,
    };
    const [outcome, reason] = answers.get(call) ?? [];
    if (outcome)
      return fakeTransformOutcomeReport({
        inputZip,
        ...script,
        outcome,
        reason: reason!,
      });
    await writeFile(cliFlag(args, "--output-zip"), `tx:${transform}:${zip}`);
    return fakeTransformReport(script);
  };
  const listPath = join(root, "parcels.csv");
  await writeFile(
    listPath,
    ["parcel_id", ...(missing.length ? missing : ["done"]), ""].join("\n"),
  );
  const { h, c, cfg, runtime, ownerFile } = await setupSharedNode(
    root,
    joined ? "hillsborough" : "pinal",
    {
      retryMs: HOUR,
      ...(joined
        ? hillsboroughConfig(join(root, "a.csv"), join(root, "p.csv"))
        : pinalConfig(listPath)),
    },
    cli,
    hooks,
  );
  t.after(() => runtime.close());
  const db = openMigratedCounty(t, root, plan);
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
  const zipAt = (location: string, content: string, cleaned = false) => {
    if (!cleaned) {
      mkdirSync(dirname(join(root, location)), { recursive: true });
      writeFileSync(join(root, location), content);
    }
    return { location, sha256: sha256(content), bytes: content.length };
  };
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
        ...zipAt(sourceArtifactKey(key), name, p.cleaned),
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
  /** Runs the feeder until it finds nothing to do. Returns what it transformed. */
  const run = async () => {
    calls.length = 0;
    await h.invoke("RecordFeeder", fips, "run", { c, plan: active.plan });
    return calls.toSorted();
  };
  return {
    root,
    db,
    h,
    cfg,
    active,
    parcel,
    zipAt,
    during,
    answers,
    run,
    /** What the fleet does when only scripts changed. */
    async newScripts(commit: string) {
      active.plan = pinalPlan(commit);
      h.advanceClock(25 * HOUR);
      const generation = cfg.counties.pinal.generation + 1;
      cfg.counties.pinal = { ...cfg.counties.pinal, generation };
      await writeOwner(ownerFile, "studio", generation);
      await h.invoke("HarvestFleet", "studio", "reconcile");
      active.plan = (await h.invoke<{ plan: CountyPlan }>(
        "HarvestFleet",
        "studio",
        "pinnedPlan",
        "pinal",
      ))!.plan;
      c.generation = generation;
      return { generation, configCommit: commit };
    },
    preview: (extra: Record<string, unknown>) =>
      ask<RedoPreview>("preview", extra),
    start: (extra: Record<string, unknown>) => ask<RedoResult>("start", extra),
    stop: (extra: Record<string, unknown>) =>
      ask<RedoStopResult>("stop", extra),
    retryGivenUp: (extra: Record<string, unknown>) =>
      ask<{ records: number }>("retryGivenUp", extra),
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
    download: async () => {
      const before = site.fetched.length;
      await advanceSource(h, c, active.plan, "assessor");
      return site.fetched.slice(before);
    },
    hasZip: (archiveId: string) =>
      existsSync(
        join(
          root,
          db
            .select()
            .from(records)
            .where(eq(records.archiveId, archiveId))
            .get()!.location,
        ),
      ),
    outputs: () => db.select().from(publications).all(),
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
const HOUR = 3_600_000;
const TAX = "transform:parcel_detail:tax";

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

  assert.deepEqual(await n.run(), ["kept: tax"]);
  assert.deepEqual(await n.download(), ["cleaned"]);
  assert.deepEqual(await n.run(), ["cleaned from download 1: tax"]);
  assert.deepEqual(await n.download(), []);

  assert.equal(n.db.$count(records).sync(), 2);
  assert.equal(n.record(cleaned).fetchedCommit, COMMIT_B);
  assert.equal(n.record(kept).fetchedCommit, null);
  for (const id of [kept, cleaned]) {
    assert.equal(n.step(id, "tax").madeCommit, null);
    assert.equal(n.step(id, "county").madeCommit, COMMIT_A);
    assert.equal(n.step(id, "county").updatedAt, 1);
  }
  assert.deepEqual(
    n
      .outputs()
      .map((o) => [o.lineage.inputArchiveId, typeof o.lineage.redoRun]),
    [
      [kept, "number"],
      [cleaned, "number"],
    ],
  );
  // A ZIP goes once nobody needs it any more.
  assert.deepEqual([n.hasZip(kept), n.hasZip(cleaned)], [true, false]);
  assert.equal((await n.status()).remaining, 0);
  assert.equal((await n.preview({ transform: "tax" })).records, 0);
});

test("a source redo downloads finished records again and then runs all their readers", async (t) => {
  const n = await countyOnB(t);
  const finished = n.parcel("finished");
  const rejected = n.parcel("rejected", {
    steps: { tax: { status: "rejected", madeCommit: null } },
  });
  n.parcel("busy", { steps: { tax: { status: "ready", madeCommit: null } } });
  n.parcel("downloaded with B", { commit: COMMIT_B });

  const preview = await n.preview({ source: "assessor" });
  assert.deepEqual(preview, {
    records: 1,
    downloads: 1,
    withoutInput: 0,
    unfinished: 2,
  });
  await n.start({ source: "assessor" });
  assert.deepEqual(await n.download(), [], "waits until the old ZIP is gone");
  assert.deepEqual(await n.run(), ["busy: tax"]);
  assert.deepEqual([n.hasZip(finished), n.hasZip(rejected)], [false, true]);

  assert.deepEqual(await n.download(), ["finished"]);
  assert.deepEqual(await n.run(), [
    "finished from download 1: county",
    "finished from download 1: sales_history",
    "finished from download 1: tax",
  ]);
  assert.equal(n.record(finished).fetchedCommit, COMMIT_B);
  assert.equal((await n.status()).remaining, 0);
});

const REJECTED = { status: "rejected", madeCommit: null } as const;

test("a named rejected record whose ZIP is lost is downloaded again, and only its rejected steps run", async (t) => {
  const n = await countyOnB(t);
  // Under B, the active version: a lost ZIP needs no newer scripts.
  const lost = n.parcel("lost", {
    commit: COMMIT_B,
    steps: { tax: { ...REJECTED, reason: "RETRY_EXHAUSTED", attempts: 13 } },
  });
  const kept = n.parcel("kept", { commit: COMMIT_B, steps: { tax: REJECTED } });
  const damaged = n.parcel("damaged", {
    commit: COMMIT_B,
    steps: { tax: REJECTED },
  });
  const other = n.parcel("other", {
    commit: COMMIT_B,
    steps: { tax: REJECTED },
  });
  const blocked = n.parcel("blocked", {
    commit: COMMIT_B,
    steps: { tax: REJECTED, county: { status: "blocked" } },
  });
  const zip = (id: string) => join(n.root, n.record(id).location);
  for (const id of [lost, other, blocked]) rmSync(zip(id));
  writeFileSync(zip(damaged), "x");
  const names = ["lost", "kept", "damaged", "blocked"];
  const some = { source: "assessor", recordKeys: names.map(recordKey) };
  const before = n.contents();

  const expected = {
    records: 1,
    downloads: 1,
    withoutInput: 0,
    unfinished: 0,
  };
  assert.deepEqual(await n.preview(some), expected);
  assert.equal((await n.preview({ source: "assessor" })).records, 0);
  assert.deepEqual(n.contents(), before);

  const untouched = () =>
    [kept, damaged, other, blocked].map((id) => [
      n.record(id),
      n.step(id, "tax"),
    ]);
  const others = untouched();
  await n.start(some);
  assert.equal(n.step(lost, "tax").status, "pending");
  assert.deepEqual(untouched(), others);
  // As after a crash that lost the answer of the first start.
  const { records, downloads } = await n.start({ ...some, requestId: "op-2" });
  assert.deepEqual([records, downloads], [1, 1]);

  assert.deepEqual(await n.download(), ["lost"]);
  assert.equal(n.record(lost).sha256, sha256("lost from download 1"));
  assert.deepEqual(await n.run(), ["lost from download 1: tax"]);
  const step = n.step(lost, "tax");
  assert.deepEqual([step.status, step.attempts], ["completed", 1]);
  assert.equal(n.step(lost, "county").updatedAt, 1);
  assert.deepEqual(
    n.outputs().map((o) => o.lineage.inputArchiveId),
    [lost],
  );
  assert.equal(n.hasZip(lost), false, "its readers are done");
  assert.deepEqual(untouched(), others);
  assert.deepEqual(await n.download(), []);
});

test("a lost record that is rejected again keeps its new ZIP", async (t) => {
  const n = await countyOnB(t);
  const id = n.parcel("one", { steps: { tax: REJECTED } });
  rmSync(join(n.root, n.record(id).location));
  await n.start({ source: "assessor", recordKeys: [recordKey("one")] });
  n.answers.set("one from download 1: tax", ["rejected", "BAD_PAGE"]);
  assert.deepEqual(await n.download(), ["one"]);
  assert.deepEqual(await n.run(), ["one from download 1: tax"]);
  assert.equal(n.step(id, "tax").reason, "BAD_PAGE");
  assert.equal(n.hasZip(id), true);
  assert.equal(n.record(id).cleanupPhase, null);
});

test("a result made from the old download does not end a source redo", async (t) => {
  const n = await countyOnB(t);
  const id = n.parcel("one");
  await n.start({ transform: "tax" });
  n.during.transform = () => n.start({ source: "assessor", requestId: "op-2" });
  assert.deepEqual(await n.run(), ["one: tax"]);
  assert.equal(n.step(id, "tax").madeCommit, COMMIT_A);
  assert.equal((await n.status()).remaining, 3);
  assert.deepEqual(await n.download(), ["one"]);
  assert.equal((await n.run()).length, 3);
  assert.equal(n.step(id, "tax").madeCommit, null);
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
  n.site.broken.add("one");
  assert.deepEqual(await n.download(), []);
  const { remaining, problems } = await n.status();
  assert.equal(remaining, 1);
  assert.equal(problems.length, 1);
  assert.equal(problems[0].status, "pending");
  assert.equal(problems[0].recordKey, recordKey("one"));
  assert.match(problems[0].lastError ?? "", /HTTP 500/);
  assert.deepEqual(n.step(id, "tax"), before);

  n.site.broken.clear();
  assert.deepEqual(await n.download(), [], "waits for its next try");
  n.h.advanceClock(HOUR);
  assert.deepEqual(await n.download(), ["one"]);
  assert.deepEqual((await n.status()).problems, []);
  assert.deepEqual(await n.run(), ["one from download 1: tax"]);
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
  assert.deepEqual(await n.run(), []);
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
  n.answers.set("failed: tax", ["retryable", "TEMPORARY"]);
  n.answers.set("rejected: tax", ["rejected", "BAD_PAGE"]);
  n.answers.set("skipped: tax", ["skipped", "NO_TAX"]);
  assert.equal((await n.run()).length, 3);

  assert.deepEqual(
    ids.map((id) => n.step(id, "tax")),
    before,
  );
  assert.deepEqual(n.outputs(), []);
  const { remaining, problems } = await n.status();
  assert.equal(remaining, 1);
  assert.deepEqual(
    problems
      .map((p) => [p.status, p.reason, p.lastError, p.recordKey])
      .sort((a, b) => (a[0]! < b[0]! ? -1 : 1)),
    [
      ["failed", "TEMPORARY", "retryable: TEMPORARY", recordKey("failed")],
      ["rejected", "BAD_PAGE", null, recordKey("rejected")],
      ["skipped", "NO_TAX", null, recordKey("skipped")],
    ],
  );
  // As for any other record, a rejected ZIP stays for another try.
  assert.deepEqual(ids.map(n.hasZip), [true, true, false]);

  n.answers.clear();
  assert.deepEqual(await n.run(), [], "waits for its next try");
  n.h.advanceClock(HOUR);
  assert.deepEqual(await n.run(), ["failed: tax"]);

  // Asked for again, the two that did not work get another try.
  const again = await n.start({ transform: "tax", requestId: "op-2" });
  assert.deepEqual([again.records, again.downloads], [2, 1]);
  assert.deepEqual(await n.run(), ["rejected: tax"]);
  assert.deepEqual(await n.download(), ["skipped"]);
  assert.deepEqual(await n.run(), ["skipped from download 1: tax"]);
  assert.deepEqual((await n.status()).problems, []);
});

test("a skipped record that is skipped again counts as redone", async (t) => {
  const n = await countyOnB(t);
  const id = n.parcel("skipped", {
    steps: { tax: { status: "skipped", reason: "OLD" } },
  });
  await n.start({ transform: "tax" });
  n.answers.set("skipped: tax", ["skipped", "NEW"]);
  await n.run();
  assert.equal(n.step(id, "tax").reason, "NEW");
  assert.equal(n.db.$count(redos).sync(), 0);
  assert.equal((await n.preview({ transform: "tax" })).records, 0);
});

test("a blocked redo holds up only the redos of its transform until it is started again", async (t) => {
  const n = await countyOnB(t);
  n.parcel("one");
  await n.start({ transform: "tax" });
  await n.start({ transform: "county", requestId: "op-2" });
  n.answers.set("one: tax", ["blocked", "INCOMPATIBLE_HANDLER"]);
  assert.deepEqual(await n.run(), ["one: county", "one: tax"]);

  n.parcel("two");
  const two = { transform: "tax", recordKeys: [recordKey("two")] };
  await n.start({ ...two, requestId: "op-3" });
  n.parcel("new", { steps: { tax: { status: "ready", madeCommit: null } } });
  assert.deepEqual(await n.run(), ["new: tax"]);
  assert.equal((await n.status()).remaining, 2);

  n.answers.clear();
  await n.start({ transform: "tax", requestId: "op-4" });
  assert.deepEqual(await n.run(), ["one: tax", "two: tax"]);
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
  await n.run();
  assert.equal(n.step(old, "tax").madeCommit, COMMIT_A);
  assert.deepEqual(n.outputs(), []);
  assert.equal((await n.status()).remaining, 1);
});

test("the same requestId twice does nothing the second time", async (t) => {
  const n = await countyOnB(t);
  n.parcel("one");
  const first = await n.start({ transform: "tax" });
  n.answers.set("one: tax", ["rejected", "BAD"]);
  await n.run();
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

test("stopping halfway keeps the new outputs and the old ones, and lets go of the ZIPs", async (t) => {
  const n = await countyOnB(t);
  const redone = n.parcel("redone");
  await n.start({ transform: "tax" });
  await n.run();
  const waiting = n.parcel("waiting", { cleaned: true });
  const downloaded = n.parcel("downloaded", { cleaned: true });
  await n.start({ transform: "tax", requestId: "op-2" });
  n.site.broken.add("waiting");
  assert.deepEqual(await n.download(), ["downloaded"]);
  const old = [waiting, downloaded].map((id) => n.step(id, "tax"));

  const stopped = await n.stop({ transform: "tax", requestId: "op-3" });
  assert.equal(stopped.stopped, 2);
  assert.equal((await n.status()).remaining, 0);
  assert.equal(n.db.$count(requests).sync(), 0);
  assert.deepEqual(await n.run(), []);
  assert.equal(n.step(redone, "tax").madeCommit, null);
  assert.deepEqual(
    [waiting, downloaded].map((id) => n.step(id, "tax")),
    old,
  );
  assert.equal(n.outputs().length, 1);
  assert.equal(n.hasZip(downloaded), false);
});

test("a result or download that arrives after the stop is dropped", async (t) => {
  const n = await countyOnB(t);
  const one = n.parcel("one");
  const two = n.parcel("two", { cleaned: true });
  await n.start({ transform: "tax" });
  n.during.fetch = () => n.stop({ transform: "tax", requestId: "op-2" });
  assert.deepEqual(await n.download(), ["two"]);
  assert.deepEqual(await n.run(), []);
  assert.deepEqual([n.hasZip(one), n.hasZip(two)], [false, false]);

  n.parcel("three");
  await n.start({ transform: "tax", requestId: "op-3" });
  n.during.transform = () => n.stop({ transform: "tax", requestId: "op-4" });
  assert.deepEqual(await n.run(), ["three: tax"]);
  assert.deepEqual(n.outputs(), []);
  assert.equal(n.db.$count(redos).sync(), 0);

  // The next redo does not take the late download for a new one.
  await n.start({ transform: "tax", requestId: "op-5" });
  await n.download();
  assert.ok((await n.run()).every((call) => !call.includes("download 1")));
  assert.equal(n.outputs().length, 3);
});

test("a late download does not end the request of another record", async (t) => {
  const n = await countyOnB(t);
  for (const name of ["one", "two"]) n.parcel(name, { cleaned: true });
  await n.start({ transform: "tax" });
  const [first, other] = n.db
    .select({ id: requests.archiveId, name: requests.row })
    .from(requests)
    .orderBy(requests.recordIndex)
    .all();
  // The second start gives the number of the running download to the other one.
  n.during.fetch = async () => {
    await n.stop({ transform: "tax", requestId: "op-2" });
    await n.start({
      transform: "tax",
      recordKeys: [recordKey(other.name)],
      requestId: "op-3",
    });
  };
  assert.deepEqual(await n.download(), [first.name]);
  assert.deepEqual(await n.download(), [other.name]);
  assert.deepEqual(await n.run(), [`${other.name} from download 2: tax`]);
  assert.deepEqual([n.hasZip(first.id!), n.hasZip(other.id!)], [false, false]);
  assert.equal(n.step(first.id!, "tax").madeCommit, COMMIT_A);
  assert.equal(n.step(other.id!, "tax").madeCommit, null);
});

test("a redo after going back to an earlier version replaces the output in between", async (t) => {
  const n = await countyOnB(t);
  // The rejected sibling keeps the ZIP, so every redo has the same input.
  const id = n.parcel("one", {
    steps: { sales_history: { status: "rejected" } },
  });
  n.answers.set("one: sales_history", ["rejected", "BAD_PAGE"]);
  await n.start({ transform: "tax" });
  await n.run();
  for (const commit of [COMMIT_C, COMMIT_B]) {
    const previous = n.active.plan;
    n.active.plan = pinalPlan(commit);
    await adoptConfig(n.db, n.active.plan, previous);
    n.db
      .insert(redos)
      .values({ archiveId: id, consumerId: TAX, status: "ready", updatedAt: 1 })
      .run();
    assert.ok((await n.run()).includes("one: tax"));
  }
  assert.deepEqual(
    n
      .outputs()
      .toSorted((a, b) => a.position - b.position)
      .map((output) => output.configCommit),
    [COMMIT_B, COMMIT_C, COMMIT_B],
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
  await n.run();

  assert.equal((await n.start({ transform: "tax" })).records, 1);
  assert.deepEqual(await n.run(), ["two: tax"]);
  assert.equal((await n.preview({ transform: "tax" })).records, 0);
});

test("a config change halfway: what is left runs with the new version, what is redone stays", async (t) => {
  const n = await countyOnB(t);
  const redone = n.parcel("redone");
  await n.start({ transform: "tax" });
  await n.run();
  n.parcel("left", { cleaned: true });
  await n.start({ transform: "tax", requestId: "op-2" });
  const open = n.parcel("open", {
    steps: { tax: { status: "ready", madeCommit: null } },
  });

  n.active.plan = pinalPlan(COMMIT_C);
  await adoptConfig(n.db, n.active.plan, pinalPlan(COMMIT_B));

  assert.deepEqual(await n.download(), ["left"]);
  assert.deepEqual(await n.run(), ["left from download 1: tax", "open: tax"]);
  assert.equal(n.step(redone, "tax").madeCommit, COMMIT_B);
  assert.equal(n.step(redone, "county").madeCommit, COMMIT_A);
  assert.equal(n.step(open, "tax").madeCommit, null);
});

test("finished records are made and downloaded again with new scripts, though the rows stay under their version", async (t) => {
  const n = await countyOnB(t);
  const one = n.parcel("one", { commit: COMMIT_B });
  const two = n.parcel("two", { commit: COMMIT_B, cleaned: true });
  await adoptConfig(n.db, n.active.plan);
  const now = await n.newScripts(COMMIT_C);
  assert.deepEqual(
    [n.active.plan.configCommit, n.active.plan.scriptsCommit],
    [COMMIT_B, COMMIT_C],
  );
  await assert.rejects(
    n.preview({ ...now, transform: "tax", configCommit: COMMIT_B }),
    rejectsWith(409, /active config version is c+, not b+/),
  );
  const { records: found, downloads } = await n.preview({
    ...now,
    transform: "tax",
  });
  assert.deepEqual([found, downloads], [2, 1]);

  await n.start({ ...now, transform: "tax" });
  assert.deepEqual(await n.download(), ["two"]);
  assert.deepEqual(await n.run(), ["one: tax", "two from download 1: tax"]);

  assert.deepEqual(
    n.outputs().map((o) => [o.configCommit, o.listedUnder, o.position]),
    [0, 1].map((position) => [COMMIT_C, COMMIT_B, position]),
  );
  for (const id of [one, two]) {
    const { madeCommit, configCommit } = n.step(id, "tax");
    assert.deepEqual([madeCommit, configCommit], [COMMIT_C, COMMIT_B]);
    assert.equal(n.step(id, "county").madeCommit, COMMIT_B);
  }
  assert.equal(n.record(two).fetchedCommit, COMMIT_C);
  assert.equal((await n.preview({ ...now, transform: "tax" })).records, 0);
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
        ...n.zipAt(assembledArtifactKey(key), "joined " + i, !!cleanupPhase),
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
  assert.deepEqual(await n.run(), ["joined 0: enriched_tax"]);
  await assert.rejects(
    n.start({ source: "permits", requestId: "op-2" }),
    rejectsWith(409, /joins cannot be redone/),
  );
});

test("each redo of a finished step gets an output of its own, all others keep theirs", () => {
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
  const redone = [0, 1].map((redoRun) =>
    transformOutputKey({ ...output, redoRun }),
  );
  assert.equal(new Set([transformOutputKey(output), ...redone]).size, 3);
});

test("nothing is redone unless an operator asks", async (t) => {
  const n = await countyOnB(t);
  const ids = [n.parcel("one"), n.parcel("two", { cleaned: true })];
  n.db.transaction((tx) => updateCatchUp(tx, COMMIT_B, ids));
  await n.h.invoke("HarvestFleet", "studio", "reconcile");
  await n.preview({ transform: "tax" });
  assert.deepEqual(await n.run(), []);
  assert.equal(n.db.$count(redos).sync(), 0);
  assert.equal(n.db.$count(requests).sync(), 0);
  assert.equal(
    n.db.$count(steps, inArray(steps.status, ["completed"])).sync(),
    6,
  );
});

test("downloads that were given up are tried again when asked, once per request", async (t) => {
  const n = await countyOnB(t);
  const row = (recordIndex: number, gaveUpAt: number | null) => ({
    sourceId: "assessor",
    configCommit: n.active.plan.configCommit,
    runId: "list-1",
    recordIndex,
    recordKey: `r-${recordIndex}`,
    row: "{}",
    attempts: 13,
    nextRetryAt: 9e12,
    gaveUpAt,
  });
  n.db
    .insert(requests)
    .values([row(1, 5), row(2, 5), row(3, null)])
    .run();
  const due = () =>
    n.db
      .select()
      .from(requests)
      .orderBy(requests.recordIndex)
      .all()
      .map((r) => r.nextRetryAt);
  const some = { source: "assessor", recordKeys: ["r-1", "r-3"] };
  assert.equal((await n.retryGivenUp(some)).records, 1);
  assert.deepEqual(due(), [0, 9e12, 9e12]);
  n.db.update(requests).set({ nextRetryAt: 9e12 }).run();
  await n.retryGivenUp(some);
  assert.deepEqual(due(), [9e12, 9e12, 9e12], "the same request again");
  const all = { source: "assessor", requestId: "op-2" };
  assert.equal((await n.retryGivenUp(all)).records, 2);
  assert.deepEqual(due(), [0, 0, 9e12]);
  await assert.rejects(
    n.retryGivenUp({ transform: "tax", requestId: "op-3" }),
    /Name a source/,
  );
});
