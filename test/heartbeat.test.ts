import { test } from "node:test";
import assert from "node:assert/strict";
import {
  heartbeatFor,
  heartbeats,
  publicIp,
  type Heartbeat,
} from "../src/heartbeat.ts";
import { readConfig, type Config } from "../src/config.ts";
import { mergeLog } from "../src/merge-log.ts";
import type { WorkerStatus } from "../src/mining-worker.ts";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

const county = {
  enabled: true,
  owner: "studio",
  generation: 1,
  state: "TX",
  fips: "48113",
  dataGroup: "Mortgage",
  site: "dallas",
  hosts: ["dallas.tx.publicsearch.us"],
  docTypes: ["MTG"],
  packagePath: "/tmp/dallas.zip",
  sha256: "a".repeat(64),
  backfill: { startFrom: "2026-12-01", through: "2026-01-01", pass: "initial" },
} as unknown as Config["counties"][string];
// Count stages only: date stages have no done_count.
const done = (stage?: object) =>
  stage && "done_count" in stage ? stage.done_count : undefined;
const counts = { delayed: 0, recent: 0, history: 3, recovery: 0 };
const now = Date.parse("2026-12-15T00:00:00Z");

test("a mining county reports RUNNING with the backfill cursor as prepare progress", () => {
  assert.deepEqual(
    heartbeatFor(
      "203.0.113.7",
      county,
      "running",
      { cursor: "2026-06-30" },
      counts,
      now,
    ),
    {
      ip_address: "203.0.113.7",
      data_group: "mortgage",
      source: "https://dallas.tx.publicsearch.us/",
      county: "48113",
      status: "RUNNING",
      stages: {
        prepare: {
          status: "RUNNING",
          progress_type: "DATE",
          target_date: "2026-01-01T00:00:00Z",
          done_date: "2026-06-30T00:00:00Z",
        },
      },
    },
  );
});

test("challenges, cooldowns and holds report BLOCKED", () => {
  for (const [state, progress] of [
    ["challenge", {}],
    ["cooldown", {}],
    ["disk-pressure", {}],
    ["assigned", { blockedUntil: now + 60000 }],
  ] as const)
    assert.equal(
      heartbeatFor("203.0.113.7", county, state, progress, counts, now)?.status,
      "BLOCKED",
    );
});

test("a finished backfill with an empty queue and no recent schedule reports COMPLETED", () => {
  const beat = heartbeatFor(
    "203.0.113.7",
    county,
    "running",
    { cursor: "2025-12-31" },
    { ...counts, history: 0 },
    now,
  );
  assert.equal(beat?.status, "COMPLETED");
  assert.equal(beat?.stages?.prepare?.status, "COMPLETED");
  assert.deepEqual(beat?.stages?.prepare, {
    status: "COMPLETED",
    progress_type: "DATE",
    target_date: "2026-01-01T00:00:00Z",
    done_date: "2026-01-01T00:00:00Z",
  });
});

test("a county that saves page images reports merged PDFs as a prepare count", () => {
  const beat = (merge: { pages: number; merged: number }, state = "running") =>
    heartbeatFor(
      "203.0.113.7",
      county,
      state,
      { cursor: "2026-06-30" },
      counts,
      now,
      merge,
    );
  assert.deepEqual(beat({ pages: 10, merged: 7 })?.stages, {
    prepare: {
      status: "RUNNING",
      progress_type: "COUNT",
      expected_count: 10,
      done_count: 7,
    },
  });
  assert.equal(
    beat({ pages: 10, merged: 10 })?.stages?.prepare?.status,
    "COMPLETED",
  );
  assert.equal(
    beat({ pages: 10, merged: 7 }, "challenge")?.stages?.prepare?.status,
    "BLOCKED",
  );
  // The county's own status still follows mining, not the merge.
  assert.equal(beat({ pages: 10, merged: 10 })?.status, "RUNNING");
  // Mining finished but a page set is still unmerged: prepare is not done.
  const finished = heartbeatFor(
    "203.0.113.7",
    county,
    "running",
    { cursor: "2025-12-31" },
    { ...counts, history: 0 },
    now,
    { pages: 10, merged: 9 },
  );
  assert.equal(finished?.status, "COMPLETED");
  assert.equal(finished?.stages?.prepare?.status, "RUNNING");
});

test("a disabled county reports STOPPED and a county without FIPS sends nothing", () => {
  assert.equal(
    heartbeatFor(
      "203.0.113.7",
      { ...county, enabled: false },
      undefined,
      null,
      null,
      now,
    )?.status,
    "STOPPED",
  );
  assert.equal(
    heartbeatFor(
      "203.0.113.7",
      { ...county, fips: undefined },
      "running",
      null,
      null,
      now,
    ),
    null,
  );
});

test("config accepts heartbeat settings and FIPS, and rejects bad values", () => {
  const base = {
    nodeId: "studio",
    storage: { provider: "filesystem", root: "/tmp/test" },
    counties: { dallas: { ...county, enabled: false } },
  };
  const cfg = readConfig(
    JSON.stringify({
      ...base,
      heartbeat: { url: "https://x.example.org/hb", ipAddress: "203.0.113.7" },
    }),
  );
  assert.equal(cfg.heartbeat?.intervalMs, 60000);
  assert.throws(() =>
    readConfig(
      JSON.stringify({
        ...base,
        heartbeat: { url: "http://x.example.org/", ipAddress: "203.0.113.7" },
      }),
    ),
  );
  assert.throws(() =>
    readConfig(
      JSON.stringify({
        ...base,
        heartbeat: { url: "https://x.example.org/", ipAddress: "nope" },
      }),
    ),
  );
  assert.throws(() =>
    readConfig(
      JSON.stringify({
        ...base,
        counties: { dallas: { ...county, enabled: false, fips: "4811" } },
      }),
    ),
  );
});

test("send with the key header, skip without a key, and stop after one STOPPED", async (t) => {
  const cfg = {
    nodeId: "studio",
    heartbeat: {
      url: "https://hb.example.org/invocations",
      ipAddress: "203.0.113.7",
      intervalMs: 60000,
    },
    counties: { dallas: county },
  } as unknown as Config;
  const sent: { url: string; headers: Record<string, string>; body: string }[] =
    [];
  const fake = (async (url: string, init: RequestInit) => {
    if (url.startsWith("http://ingress")) {
      const json = url.includes("/HarvestFleet/")
        ? { counties: { dallas: "running" } }
        : url.includes("/HarvestCounty/")
          ? { cursor: "2026-06-30" }
          : counts;
      return new Response(JSON.stringify(json));
    }
    sent.push({
      url,
      headers: init.headers as Record<string, string>,
      body: String(init.body),
    });
    return new Response("{}", { status: 200 });
  }) as typeof fetch;
  assert.deepEqual(
    await heartbeats("http://ingress", async () => cfg, undefined, fake)(),
    [],
  );
  const dir = await mkdtemp(join(tmpdir(), "merge-log-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const merges = mergeLog(dir);
  const beat = heartbeats(
    "http://ingress",
    async () => cfg,
    "k",
    fake,
    undefined,
    merges,
  );
  assert.deepEqual(await beat(), [
    { county: "dallas", status: "RUNNING", http: 200 },
  ]);
  assert.equal(
    JSON.parse(sent[0].body).input.stages.prepare.progress_type,
    "DATE",
  );
  await merges.record("dallas", "documents/TX/dallas/2024/1/", true);
  await merges.record("dallas", "documents/TX/dallas/2024/2/", false);
  await beat();
  assert.deepEqual(JSON.parse(sent.at(-1)!.body).input.stages.prepare, {
    status: "RUNNING",
    progress_type: "COUNT",
    expected_count: 2,
    done_count: 1,
  });
  assert.equal(sent[0].headers["x-api-key"], "k");
  assert.equal(
    JSON.parse(sent[0].body).input.source,
    "https://dallas.tx.publicsearch.us/",
  );
  cfg.counties.dallas = { ...county, enabled: false };
  assert.equal((await beat())[0].status, "STOPPED");
  // The stopped beat still carries how far the county got.
  assert.deepEqual(JSON.parse(sent.at(-1)!.body).input.stages.prepare, {
    status: "STOPPED",
    progress_type: "COUNT",
    expected_count: 2,
    done_count: 1,
  });
  assert.deepEqual(await beat(), []);
});

test("publicIp keeps the last valid address and ignores bad answers", async () => {
  const answers = ["198.51.100.9\n", "not an ip", "203.0.113.4"];
  let calls = 0;
  const fake = (async () =>
    new Response(answers[calls++] ?? "")) as unknown as typeof fetch;
  const ip = publicIp(fake, "http://check", 0);
  assert.equal(await ip(), "198.51.100.9");
  assert.equal(await ip(), "198.51.100.9");
  assert.equal(await ip(), "203.0.113.4");
  const cached = publicIp(fake, "http://check", 3600000);
  calls = 0;
  assert.equal(await cached(), "198.51.100.9");
  assert.equal(await cached(), "198.51.100.9");
  assert.equal(calls, 1);
});

test("heartbeats use the detected address when none is configured", async () => {
  const cfg = {
    nodeId: "n",
    heartbeat: { url: "https://hb.example/x", intervalMs: 60000 },
    counties: {},
  } as unknown as Config;
  const none = heartbeats(
    "http://ingress",
    async () => cfg,
    "k",
    (async () => new Response("{}")) as unknown as typeof fetch,
    async () => undefined,
  );
  assert.deepEqual(await none(), []);
});

test("countyFips looks a county up by state and config name", async () => {
  const { countyFips } = await import("../src/fips.ts");
  assert.equal(countyFips("hillsborough", { state: "FL" }), "12057");
  for (const [name, state, fips] of [
    ["lake-fl", "FL", "12069"],
    ["pima-az", "AZ", "04019"],
    ["pinal-az", "AZ", "04021"],
    ["san-diego-ca", "CA", "06073"],
    ["san-bernardino-ca", "CA", "06071"],
  ])
    assert.equal(countyFips(name, { state }), fips, name);
  assert.equal(countyFips("hillsborough", { state: "NH" }), "33011");
  assert.equal(countyFips("miami-dade", { state: "FL" }), "12086");
  assert.equal(countyFips("St Johns County", { state: "FL" }), "12109");
  assert.equal(countyFips("maricopa", { state: "AZ" }), "04013");
  assert.equal(countyFips("bexar", { state: "TX" }), "48029");
  assert.equal(
    countyFips("dallas-or", { state: "TX", fips: "48113" }),
    "48113",
  );
  assert.equal(countyFips("nowhere", { state: "TX" }), undefined);
  const tax = { state: "CA", prepare: {}, dataGroup: "Tax" };
  assert.equal(countyFips("san-diego-ca-tax", tax), "06073");
  assert.equal(countyFips("san-diego-other", tax), undefined);
  assert.equal(
    countyFips("sacramento-tax", {
      ...tax,
      prepare: { county: "San Diego" },
    }),
    "06073",
  );
  assert.equal(
    countyFips("dekalb-permits", {
      state: "GA",
      prepare: { county: "De Kalb" },
    }),
    "13089",
  );
});

test("CLI heartbeats use the configured county but read progress by entry name", async () => {
  const cfg = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root: "/tmp/test" },
      heartbeat: {
        url: "https://hb.example.org/send",
        ipAddress: "203.0.113.7",
      },
      counties: {
        "parcel-sales": {
          ...county,
          state: "CA",
          fips: undefined,
          dataGroup: "Sales History",
          prepare: { source: "a.example", county: "San_Diego" },
        },
      },
    }),
  );
  const requests: string[] = [];
  const beats: Heartbeat[] = [];
  const send = (async (url: string, init: RequestInit) => {
    if (url === cfg.heartbeat!.url)
      beats.push(JSON.parse(String(init.body)).input);
    else requests.push(new URL(url).pathname);
    return Response.json({});
  }) as typeof fetch;
  await heartbeats("http://ingress", async () => cfg, "key", send)();
  assert.ok(requests.includes("/MiningWorker/parcel-sales-prepare/status"));
  assert.deepEqual(
    beats.map((b) => [b.county, b.data_group]),
    [["06073", "sales_history"]],
  );
});

const publishing = {
  ...county,
  publish: { enabled: true, dryRun: false },
} as unknown as Config["counties"][string];
const built = {
  stage: "published" as const,
  counts: { documents: 12, built: 10, failed: 2, loans: 10, uploaded: 10 },
  lastBuild: { docSetHash: "h", cid: "bafy-new", loans: 10, at: now },
  last: { at: now, cid: "bafy-new", loans: 10, docSetHash: "h" },
};

test("a publishing county reports transform, upload and publish counts", () => {
  const beat = heartbeatFor(
    "203.0.113.7",
    publishing,
    "running",
    { cursor: "2026-06-30" },
    counts,
    now,
    null,
    built,
  );
  assert.equal(beat?.status, "RUNNING");
  assert.deepEqual(beat?.stages?.transform, {
    status: "RUNNING",
    progress_type: "COUNT",
    expected_count: 12,
    done_count: 10,
  });
  for (const stage of ["upload", "publish"] as const)
    assert.deepEqual(beat?.stages?.[stage], {
      status: "COMPLETED",
      progress_type: "COUNT",
      expected_count: 10,
      done_count: 10,
    });
  assert.equal(beat?.stages?.prepare?.progress_type, "DATE");
  // A new build not yet published: publish shows none of its loans.
  const pending = heartbeatFor(
    "203.0.113.7",
    publishing,
    "running",
    { cursor: "2026-06-30" },
    counts,
    now,
    null,
    {
      ...built,
      stage: "dry-run",
      lastBuild: { ...built.lastBuild, cid: "bafy-next" },
    },
  );
  assert.equal(done(pending?.stages?.publish), 0);
  assert.equal(pending?.stages?.publish?.status, "RUNNING");
  // A dry run never uploads: those stages are STOPPED.
  const dry = heartbeatFor(
    "203.0.113.7",
    { ...publishing, publish: { enabled: true, dryRun: true } } as never,
    "running",
    { cursor: "2026-06-30" },
    counts,
    now,
    null,
    { ...built, stage: "dry-run", last: undefined },
  );
  assert.equal(dry?.stages?.upload?.status, "STOPPED");
  assert.equal(dry?.stages?.publish?.status, "STOPPED");
  // No publish stages until publishing is enabled and has run.
  assert.equal(
    heartbeatFor("203.0.113.7", county, "running", {}, counts, now, null, built)
      ?.stages?.transform,
    undefined,
  );
  assert.equal(
    heartbeatFor("203.0.113.7", publishing, "running", {}, counts, now, null, {
      stage: "idle",
    })?.stages?.transform,
    undefined,
  );
});

test("a stopped publishing county keeps its counts, with unfinished stages STOPPED", () => {
  const beat = heartbeatFor(
    "203.0.113.7",
    { ...publishing, enabled: false } as never,
    undefined,
    { cursor: "2026-06-30" },
    counts,
    now,
    null,
    { ...built, stage: "failed" },
  );
  assert.equal(beat?.status, "STOPPED");
  assert.deepEqual(beat?.stages?.transform, {
    status: "STOPPED",
    progress_type: "COUNT",
    expected_count: 12,
    done_count: 10,
  });
  assert.equal(done(beat?.stages?.upload), 10);
  assert.equal(done(beat?.stages?.publish), 10);
  assert.equal(beat?.stages?.prepare?.status, "STOPPED");
});

test("a failed publish, or one blocked for over a day, reports BLOCKED", () => {
  const beat = (s: object) =>
    heartbeatFor(
      "203.0.113.7",
      publishing,
      "running",
      { cursor: "2026-06-30" },
      counts,
      now,
      null,
      { ...built, ...s },
    );
  const failed = beat({
    stage: "failed",
    error: "hash failed",
    failingSince: now,
  });
  assert.equal(failed?.status, "BLOCKED");
  assert.equal(failed?.stages?.transform?.status, "BLOCKED");
  // Waiting on a person (a token, a replace decision): BLOCKED after a day.
  assert.equal(
    beat({ stage: "blocked", failingSince: now - 3600000 })?.status,
    "RUNNING",
  );
  assert.equal(
    beat({ stage: "blocked", failingSince: now - 86400001 })?.status,
    "BLOCKED",
  );
  // A finished, published county stays COMPLETED.
  const done = heartbeatFor(
    "203.0.113.7",
    publishing,
    "running",
    { cursor: "2025-12-31" },
    { ...counts, history: 0 },
    now,
    null,
    built,
  );
  assert.equal(done?.status, "COMPLETED");
});

test("the heartbeat sends multi-word data groups in snake_case, as heartbeat-ingest expects", () => {
  const group = (dataGroup: string) =>
    heartbeatFor(
      "203.0.113.7",
      { ...county, dataGroup } as Config["counties"][string],
      "running",
      {},
      counts,
      now,
    )?.data_group;
  assert.equal(group("Sales History"), "sales_history");
  assert.equal(group("Property Improvement"), "property_improvement");
  assert.equal(group("Tax"), "tax");
});

test("the heartbeat reports the county's own data group, not a fixed one", () => {
  const permits = {
    ...county,
    dataGroup: "Permit",
  } as Config["counties"][string];
  assert.equal(
    heartbeatFor("203.0.113.7", permits, "running", {}, counts, now)
      ?.data_group,
    "permit",
  );
});

async function workerBeat(
  workers: Record<string, WorkerStatus>,
  mode: "publish" | "prepare" | "dry" = "publish",
  site?: string,
  input: "list" | "backfill" | "recent" = "backfill",
  uploaded = 0,
  days?: Parameters<typeof heartbeats>[7],
  enabled = true,
) {
  const prepareOnly = mode === "prepare";
  const cfg = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root: "/tmp/test" },
      heartbeat: {
        url: "https://hb.example.org/send",
        ipAddress: "203.0.113.7",
      },
      counties: {
        dallas: {
          ...county,
          enabled,
          backfill: input === "backfill" ? county.backfill : undefined,
          recent:
            input === "recent"
              ? { lookbackDays: 2, runAt: "04:00", timeZone: "UTC" }
              : undefined,
          prepare: {
            list: input === "list" ? "/tmp/parcels.csv" : undefined,
            workflowZip: "/tmp/workflow.zip",
            sha256: "a".repeat(64),
            transform: prepareOnly
              ? undefined
              : { packagePath: "/tmp/permit.zip", sha256: "b".repeat(64) },
          },
          publish: prepareOnly
            ? undefined
            : { enabled: true, dryRun: mode === "dry" },
        },
      },
    }),
  );
  let body: Heartbeat | undefined;
  const paths: string[] = [];
  const send = (async (url: string, init: RequestInit) => {
    if (url.startsWith("http://ingress")) paths.push(new URL(url).pathname);
    if (url.includes("/HarvestFleet/"))
      return Response.json({ counties: { dallas: site } });
    const stage = url.match(/\/MiningWorker\/dallas-(\w+)\/status$/)?.[1];
    if (stage) return Response.json(workers[stage] ?? null);
    if (url === cfg.heartbeat!.url) body = JSON.parse(String(init.body)).input;
    return Response.json({});
  }) as typeof fetch;
  await heartbeats(
    "http://ingress",
    async () => cfg,
    "key",
    send,
    undefined,
    undefined,
    async (work) => {
      assert.equal(work, "data/publish-runs/dallas/mortgage");
      return uploaded;
    },
    days ?? (async () => ({ days: {}, uploaded: [], published: [] })),
  )();
  if (prepareOnly)
    assert.deepEqual(paths, [
      "/HarvestFleet/studio/status",
      "/MiningWorker/dallas-prepare/status",
    ]);
  assert.ok(body);
  return body;
}

test("CLI county reports the preparation cursor, validated inputs and hourly publication independently", async () => {
  const beat = await workerBeat({
    prepare: { cursor: "2026-06-30" },
    transform: { prepared: 13, validated: 10 },
    publish: { published: 6 },
  });
  const stage = {
    progress_type: "DATE",
    status: "RUNNING",
    target_date: "2026-01-01T00:00:00Z",
    done_date: "2026-06-30T00:00:00Z",
  };
  assert.deepEqual(beat.stages, {
    prepare: stage,
    transform: stage,
    upload: stage,
    publish: stage,
  });
});

test("CLI backfill completes only once both queues have drained", async () => {
  const done = (validated: number, published: number) =>
    workerBeat({
      prepare: { cursor: "2025-12-31" },
      transform: { prepared: 6, validated },
      publish: { published },
    });
  assert.equal((await done(4, 4)).status, "RUNNING");
  assert.equal((await done(6, 4)).status, "RUNNING");
  assert.equal((await done(6, 6)).status, "COMPLETED");
});

test("CLI worker errors block the county and only the affected stages", async () => {
  const beat = await workerBeat({
    prepare: { cursor: "2026-10-01" },
    transform: { prepared: 6, validated: 5, error: "transform failed" },
    publish: { published: 5 },
  });
  assert.equal(beat.status, "BLOCKED");
  assert.equal(beat.stages?.prepare?.status, "RUNNING");
  assert.equal(beat.stages?.transform?.status, "BLOCKED");
  // Caught up with what is prepared, but the range is not done yet.
  assert.equal(beat.stages?.publish?.status, "RUNNING");
});

test("a dry CLI run drains validation without waiting for uploads or an Atlas PR", async () => {
  const beat = await workerBeat(
    {
      prepare: { cursor: "2025-12-31" },
      transform: { prepared: 5, validated: 5 },
    },
    "dry",
  );
  assert.equal(beat.status, "COMPLETED");
  assert.equal(beat.stages?.upload?.status, "STOPPED");
  assert.equal(beat.stages?.publish?.status, "STOPPED");
});

test("CLI heartbeat doesn't mark a finished backfill complete while the transformer is catching up", async () => {
  const beat = await workerBeat({
    prepare: { cursor: "2025-12-31", prepared: 7 },
    transform: { prepared: 5, validated: 5 },
    publish: { published: 5 },
  });
  assert.equal(beat.status, "RUNNING");
  assert.equal(beat.stages?.transform?.status, "RUNNING");
});

test("a busy or unreported CLI transformer has not yet confirmed its queue is empty", async () => {
  for (const transform of [null, { running: true }]) {
    const beat = await workerBeat({
      prepare: { cursor: "2025-12-31" },
      ...(transform && { transform }),
      publish: { published: 0 },
    });
    assert.equal(beat.status, "RUNNING");
    assert.equal(beat.stages?.transform?.status, "RUNNING");
  }
});

test("a prepare-only CLI county reports cooldown without calling unconfigured services", async () => {
  const beat = await workerBeat(
    { prepare: { blockedUntil: Date.now() + 60000 } },
    "prepare",
  );
  assert.equal(beat.status, "BLOCKED");
  assert.equal(beat.stages?.prepare?.status, "BLOCKED");
  assert.equal(beat.stages?.transform, undefined);
  assert.equal(beat.stages?.publish, undefined);
});

test("a site hold blocks CLI preparation while the local workers can finish", async () => {
  const beat = await workerBeat(
    {
      prepare: { cursor: "2026-06-30" },
      transform: { prepared: 1, validated: 1 },
      publish: { published: 1 },
    },
    "publish",
    "challenge",
  );
  assert.equal(beat.status, "BLOCKED");
  assert.equal(beat.stages?.prepare?.status, "BLOCKED");
  // Caught up with what is prepared, but the range is not done yet.
  assert.equal(beat.stages?.publish?.status, "RUNNING");
});

test("list heartbeats use the full input for every enabled stage, even before the first batch lands", async () => {
  const beat = await workerBeat(
    {
      prepare: { expected: 200, prepared: 0, running: true },
      transform: { prepared: 0, validated: 0 },
      publish: { published: 0 },
    },
    "publish",
    undefined,
    "list",
  );
  const waiting = {
    progress_type: "COUNT",
    status: "RUNNING",
    expected_count: 200,
    done_count: 0,
  };
  assert.deepEqual(beat.stages, {
    prepare: waiting,
    transform: waiting,
    upload: waiting,
    publish: waiting,
  });
  assert.equal(beat.status, "RUNNING");
});

test("a stopped list county keeps the counts its workers reached", async () => {
  const beat = await workerBeat(
    {
      prepare: { expected: 20, prepared: 20 },
      transform: { prepared: 20, validated: 12 },
      publish: { published: 0, error: "Atlas refused" },
    },
    "publish",
    undefined,
    "list",
    0,
    undefined,
    false,
  );
  assert.equal(beat.status, "STOPPED");
  assert.deepEqual(
    Object.fromEntries(
      Object.entries(beat.stages!).map(([k, s]) => [k, [s.status, done(s)]]),
    ),
    {
      prepare: ["COMPLETED", 20],
      transform: ["STOPPED", 12],
      upload: ["STOPPED", 0],
      publish: ["STOPPED", 0],
    },
  );
});

test("an initializing list never reports completion at zero, even between worker calls", async () => {
  for (const archived of [0, 50]) {
    const beat = await workerBeat(
      {
        prepare: { prepared: archived },
        transform: { validated: archived },
        publish: { published: archived },
      },
      "publish",
      undefined,
      "list",
    );
    assert.equal(beat.status, "RUNNING");
    for (const [name, stage] of Object.entries(beat.stages!))
      assert.equal(stage.status, "RUNNING", name);
  }
});

test("an edited list excludes previously mined rows removed from this input", async () => {
  const beat = await workerBeat(
    {
      prepare: { expected: 100, prepared: 70, outsideList: 100 },
      transform: { prepared: 170, validated: 160 },
      publish: { published: 130 },
    },
    "publish",
    undefined,
    "list",
  );
  const stage = (done_count: number) => ({
    progress_type: "COUNT",
    expected_count: 100,
    done_count,
    status: "RUNNING",
  });
  assert.deepEqual(beat.stages, {
    prepare: stage(70),
    transform: stage(60),
    upload: stage(30),
    publish: stage(30),
  });
});

test("uploaded records stay visible while Atlas is pending or refuses a proposal", async () => {
  for (const publish of [{ running: true }, { error: "proposal failed" }, {}]) {
    const beat = await workerBeat(
      {
        prepare: { expected: 200, prepared: 200 },
        transform: { prepared: 200, validated: 200 },
        publish: {
          published: publish.running || publish.error ? 100 : 200,
          ...publish,
        },
      },
      "publish",
      undefined,
      "list",
      200,
    );
    const status = publish.running
      ? "RUNNING"
      : publish.error
        ? "BLOCKED"
        : "COMPLETED";
    assert.equal(beat.status, status);
    assert.equal(beat.stages?.publish?.status, status);
    assert.equal(
      done(beat.stages?.publish),
      status === "COMPLETED" ? 200 : 100,
    );
    assert.equal(beat.stages?.upload?.status, "COMPLETED");
    assert.equal(done(beat.stages?.upload), 200);
  }
});

test("recent-only preparation reports closed local days, with record counts downstream", async (t) => {
  t.mock.timers.enable({
    apis: ["Date"],
    now: Date.parse("2026-12-16T04:15:00Z"),
  });
  const latest = (prepare: WorkerStatus) =>
    workerBeat(
      {
        prepare,
        transform: { prepared: 8, validated: 6 },
        publish: { published: 4 },
      },
      "publish",
      undefined,
      "recent",
    );
  const first = {
    progress_type: "DATE",
    status: "RUNNING",
    target_date: "2026-12-14T00:00:00Z",
  };
  assert.deepEqual((await latest({})).stages?.prepare, first);
  const active = await latest({
    recent: { from: "2026-12-14", to: "2026-12-14", through: "2026-12-16" },
  });
  assert.deepEqual(active.stages?.prepare, {
    ...first,
    done_date: "2026-12-15T00:00:00Z",
  });
  for (const stage of ["transform", "upload", "publish"] as const)
    assert.equal(active.stages?.[stage]?.progress_type, "COUNT");
  const idle = await latest({ lastRecent: "2026-12-16" });
  assert.deepEqual(idle.stages?.prepare, {
    progress_type: "DATE",
    status: "COMPLETED",
    target_date: "2026-12-15T00:00:00Z",
    done_date: "2026-12-15T00:00:00Z",
  });
  assert.equal(idle.status, "RUNNING");
});

test("a previous daily lookback cannot keep a finished CSV running", async () => {
  const beat = await workerBeat(
    {
      prepare: {
        recent: { from: "2026-12-14", to: "2026-12-15", through: "2026-12-16" },
        prepared: 2,
        expected: 2,
      },
    },
    "prepare",
    undefined,
    "list",
  );
  assert.equal(beat.stages?.prepare?.status, "COMPLETED");
  assert.equal(beat.status, "COMPLETED");
});

test("a CLI backfill reports transform, upload and publish as date coverage behind prepare", async (t) => {
  t.mock.timers.enable({
    apis: ["Date"],
    now: Date.parse("2026-12-17T04:00:00Z"),
  });
  const name = (date: string, n: number) => `${date}-backfill-full-000${n}.zip`;
  const day = (
    date: string,
    n: number,
    validated: number[],
    failed: number[] = [],
  ) => ({
    records: Array.from({ length: n }, (_, i) => name(date, i + 1)),
    validated: validated.map((i) => name(date, i)),
    failed: failed.map((i) => name(date, i)),
  });
  const days = {
    "2026-11-30": day("2026-11-30", 2, [1, 2]),
    "2026-11-29": day("2026-11-29", 2, [1], [2]),
    "2026-11-28": day("2026-11-28", 1, []),
    "2026-11-27": day("2026-11-27", 1, [1]),
  };
  const beat = (published: string[], uploaded: string[]) =>
    workerBeat(
      {
        prepare: { cursor: "2026-11-27" },
        transform: { prepared: 6, validated: 4 },
        publish: { published: published.length },
      },
      "publish",
      undefined,
      "backfill",
      uploaded.length,
      async (prepareRoot, work) => {
        assert.equal(prepareRoot, "data/prepare/dallas/mortgage");
        assert.equal(work, "data/publish-runs/dallas/mortgage");
        return { days, uploaded, published };
      },
    );
  const target = "2026-01-01T00:00:00Z";
  const running = {
    progress_type: "DATE",
    status: "RUNNING",
    target_date: target,
  };
  const both = [name("2026-11-30", 1), name("2026-11-30", 2)];
  const done = await beat(both, [...both, name("2026-11-29", 1)]);
  assert.deepEqual(done.stages?.transform, {
    ...running,
    done_date: "2026-11-29T00:00:00Z",
  });
  assert.deepEqual(done.stages?.upload, {
    ...running,
    done_date: "2026-11-29T00:00:00Z",
  });
  assert.deepEqual(done.stages?.publish, {
    ...running,
    done_date: "2026-11-30T00:00:00Z",
  });
  const none = await beat([], []);
  assert.deepEqual(none.stages?.publish, running);
  assert.deepEqual(none.stages?.upload, running);
  // Counts that look complete don't make an uncovered range COMPLETED.
  const other = ["a", "b", "c", "d"].map((n) => n + ".zip");
  const counted = await beat(other, other);
  assert.deepEqual(counted.stages?.publish, running);
  assert.deepEqual(counted.stages?.upload, running);
});

test("failed records keep a CLI stage running, while a failed stage still blocks", async () => {
  const beat = (error: string) =>
    workerBeat({
      prepare: { cursor: "2026-10-01" },
      transform: { prepared: 10, validated: 6, error },
      publish: { published: 6 },
    });
  const records = await beat("Transform or validation failed");
  assert.equal(records.status, "RUNNING");
  assert.equal(records.stages?.transform?.status, "RUNNING");
  const stopped = await beat("transform failed");
  assert.equal(stopped.status, "BLOCKED");
  assert.equal(stopped.stages?.transform?.status, "BLOCKED");
});
