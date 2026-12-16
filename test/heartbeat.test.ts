import { test } from "node:test";
import assert from "node:assert/strict";
import { heartbeatFor, heartbeats, publicIp } from "../src/heartbeat.ts";
import { readConfig, type Config } from "../src/config.ts";
import { mergeLog } from "../src/merge-log.ts";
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
  assert.equal(pending?.stages?.publish?.done_count, 0);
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
