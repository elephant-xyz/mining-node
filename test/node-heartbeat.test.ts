import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import type { Config } from "../src/config.ts";
import { publishPhase } from "../src/heartbeat.ts";
import {
  CONFIG_FIELDS,
  installedCliVersion,
  NODE_BEAT_MS,
  NODE_HEARTBEAT_URL,
  nodeHeartbeatFor,
  nodeHeartbeats,
  type NodeReadings,
} from "../src/node-heartbeat.ts";
import { runningVersion } from "../src/updates.ts";

const GB = 1_000_000_000;

function config(root: string, extra: Partial<Config> = {}) {
  return {
    nodeId: "studio",
    heartbeat: { ipAddress: "203.0.113.7", intervalMs: 60000 },
    storage: { provider: "filesystem", root },
    transformConcurrency: 8,
    counties: {
      pinal: {
        enabled: true,
        owner: "studio",
        dataGroups: ["Tax", "County"],
        proxy: "http://user:secret@proxy.example.org:8080",
      },
      gaston: { enabled: true, owner: "other", dataGroups: ["County"] },
    },
    ...extra,
  } as unknown as Config;
}

const readings: NodeReadings = {
  ip: "203.0.113.7",
  cliVersion: "2.4.1",
  cores: 10,
  os: "darwin",
  arch: "arm64",
  cpuModel: "Apple M2 Ultra",
  usedCores: 2.345,
  memoryTotal: 32 * GB,
  memoryFree: 8 * GB,
  diskTotal: 1000 * GB,
  diskFree: 400 * GB,
  restateUp: true,
  startedAt: Date.parse("2026-12-28T10:00:00Z"),
};

test("a node beat carries the machine, the settings hash and no config text", () => {
  const beat = nodeHeartbeatFor(config("/data"), readings, () => undefined)!;
  assert.equal(beat.ip_address, "203.0.113.7");
  assert.equal(beat.node_id, "studio");
  assert.equal(beat.status, "RUNNING");
  assert.equal(beat.node_version, runningVersion);
  assert.equal(beat.cli_version, "2.4.1");
  assert.equal(beat.cpu_cores, 10);
  assert.equal(beat.cpu_used_cores, 2.35);
  assert.equal(beat.memory_used_bytes, 24 * GB);
  assert.equal(beat.disk_free_bytes, 400 * GB);
  assert.equal(beat.disk_level, "NORMAL");
  assert.equal(beat.started_at, "2026-12-28T10:00:00.000Z");
  assert.equal(beat.restate_up, true);
  assert.equal(beat.dashboard_enabled, true);
  assert.equal(beat.transform_concurrency, 8);
  assert.equal(beat.publish_concurrency, 6);
  // Only counties this node owns.
  assert.equal(beat.counties_enabled_count, 1);
  assert.match(beat.config_sha256, /^[0-9a-f]{64}$/);
  assert.equal(beat.issue, undefined);
  const raw = JSON.stringify(beat);
  for (const secret of ["secret", "proxy", "/data", "pinal"])
    assert.ok(!raw.includes(secret), secret + " was sent");
});

test("the settings hash changes with the configuration fields only", () => {
  const hash = (cfg: Config, r = readings) =>
    nodeHeartbeatFor(cfg, r, () => undefined)!.config_sha256;
  const base = hash(config("/data"));
  assert.equal(hash(config("/elsewhere")), base);
  assert.notEqual(hash(config("/data", { transformConcurrency: 4 })), base);
  // Readings are not configuration: the same vertex on every beat.
  assert.equal(
    hash(config("/data"), {
      ...readings,
      memoryFree: 1,
      diskFree: 2,
      usedCores: 9,
    }),
    base,
  );
  // The machine is.
  assert.notEqual(
    hash(config("/data"), {
      ...readings,
      memoryTotal: readings.memoryTotal * 2,
    }),
    base,
  );
  assert.notEqual(
    hash(config("/data"), { ...readings, cpuModel: "Other CPU" }),
    base,
  );
});

test("config_sha256 is heartbeat-node-ingest's: sorted configuration fields, no whitespace", () => {
  const beat = nodeHeartbeatFor(config("/data"), readings, () => undefined)!;
  const sent = Object.fromEntries(
    [...CONFIG_FIELDS]
      .sort()
      .filter((k) => beat[k] !== undefined)
      .map((k) => [k, beat[k]]),
  );
  assert.equal(
    beat.config_sha256,
    createHash("sha256").update(JSON.stringify(sent)).digest("hex"),
  );
  assert.equal(beat.os, "darwin");
  assert.equal(beat.arch, "arm64");
  assert.equal(beat.cpu_model, "Apple M2 Ultra");
  // Blank or overlong facts are left out rather than refused.
  const odd = nodeHeartbeatFor(
    config("/data"),
    { ...readings, cpuModel: "  ", os: "x".repeat(65) },
    () => undefined,
  )!;
  assert.equal(odd.cpu_model, undefined);
  assert.equal(odd.os, undefined);
});

test("Restate down or a full disk makes the node BLOCKED with a STOP issue", () => {
  const since = Date.parse("2026-12-28T11:00:00Z");
  const down = nodeHeartbeatFor(
    config("/data"),
    { ...readings, restateUp: false },
    () => since,
  )!;
  assert.equal(down.status, "BLOCKED");
  assert.equal(down.issue, "RESTATE_DOWN");
  assert.equal(down.issue_severity, "STOP");
  assert.equal(down.issue_since, "2026-12-28T11:00:00.000Z");
  const full = nodeHeartbeatFor(
    config("/data"),
    { ...readings, diskLevel: "critical" },
    () => undefined,
  )!;
  assert.equal(full.status, "BLOCKED");
  assert.equal(full.issue, "DISK_FULL");
  assert.equal(full.disk_level, "CRITICAL");
  // Low space slows mining but does not stop it.
  const low = nodeHeartbeatFor(
    config("/data"),
    { ...readings, diskLevel: "low" },
    () => undefined,
  )!;
  assert.equal(low.status, "RUNNING");
  assert.equal(low.disk_level, "LOW");
});

test("no node beat without a valid node id or CLI version", () => {
  assert.equal(
    nodeHeartbeatFor(
      config("/data", { nodeId: "Not Valid" }),
      readings,
      () => undefined,
    ),
    null,
  );
  assert.equal(
    nodeHeartbeatFor(
      config("/data"),
      { ...readings, cliVersion: "2.4.1-local" },
      () => undefined,
    ),
    null,
  );
});

test("the installed CLI version is the newest release cache entry", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "cli-cache-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const hash = "a".repeat(64);
  for (const v of ["2.9.0", "2.10.1", "2.10.0"])
    await mkdir(join(dir, `${v}-${hash}`));
  await mkdir(join(dir, "not-a-release"));
  assert.equal(
    await installedCliVersion([dir, join(dir, "missing")]),
    "2.10.1",
  );
  assert.equal(await installedCliVersion([join(dir, "missing")]), undefined);
});

test("node beats go to /heartbeat/node every five minutes and pause an hour after a 4xx", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "node-beat-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const cli = join(root, "cli");
  await mkdir(join(cli, "2.4.1-" + "b".repeat(64)), { recursive: true });
  const posted: Record<string, unknown>[] = [];
  let status = 200;
  const send = (async (url: string, init: RequestInit) => {
    if (url.startsWith("http://ingress")) {
      if (url.endsWith("/HarvestFleet/studio/status"))
        return Response.json({
          update: { version: "0.1.700" },
          draining: true,
        });
      if (url.endsWith("/GarbageCollector/studio/status"))
        return Response.json({ diskPressure: { level: "low" } });
      return new Response("not found", { status: 404 });
    }
    assert.equal(url, NODE_HEARTBEAT_URL);
    posted.push(JSON.parse(String(init.body)).input);
    return new Response("{}", { status });
  }) as typeof fetch;
  const beat = nodeHeartbeats(
    "http://ingress",
    async () => config(root),
    send,
    async () => undefined,
    [cli],
  );
  const now = Date.now();
  assert.equal(await beat(now), 200);
  assert.equal(posted.length, 1);
  assert.equal(posted[0].update_version, "0.1.700");
  assert.equal(posted[0].draining, true);
  assert.equal(posted[0].disk_level, "LOW");
  assert.equal(posted[0].restate_up, true);
  assert.equal(posted[0].cli_version, "2.4.1");
  // Not again within five minutes.
  assert.equal(await beat(now + 60000), undefined);
  status = 404;
  assert.equal(await beat(now + NODE_BEAT_MS), 404);
  assert.equal(await beat(now + 2 * NODE_BEAT_MS), undefined);
  assert.equal(posted.length, 2);
  status = 200;
  assert.equal(await beat(now + NODE_BEAT_MS + 3600000), 200);
});

test("heartbeat: false sends no node beat", async () => {
  let calls = 0;
  const send = (async () => {
    calls++;
    return new Response("{}");
  }) as unknown as typeof fetch;
  const beat = nodeHeartbeats(
    "http://ingress",
    async () => config("/data", { heartbeat: false }),
    send,
  );
  assert.equal(await beat(), undefined);
  assert.equal(calls, 0);
});

test("the shared publisher's stage maps to a lexicon publish phase", () => {
  assert.equal(publishPhase("ingesting", false), "READING");
  assert.equal(publishPhase("building", true), "BUILDING");
  assert.equal(publishPhase("failed", true), "FAILED");
  assert.equal(publishPhase("blocked", false), "BLOCKED");
  assert.equal(publishPhase("published", true), "REVIEW");
  assert.equal(publishPhase("idle", false), "IDLE");
  assert.equal(publishPhase("dry-run", false), "IDLE");
});
