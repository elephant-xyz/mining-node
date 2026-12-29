import assert from "node:assert/strict";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import type { Config } from "../src/config.ts";
import { publishPhase } from "../src/heartbeat.ts";
import {
  effectiveTimes,
  isoSecond,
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

test("a node beat carries the machine, the settings and no config text", () => {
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
  assert.match(beat.machine_effective_at, /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$/);
  assert.match(beat.settings_effective_at, /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$/);
  assert.equal(beat.issue, undefined);
  const raw = JSON.stringify(beat);
  for (const secret of ["secret", "proxy", "/data", "pinal"])
    assert.ok(!raw.includes(secret), secret + " was sent");
});

test("effective_at stays put until the machine or the settings change", () => {
  const times = effectiveTimes("/nonexistent/never-written.json");
  const t0 = Date.parse("2026-12-28T10:00:00.700Z");
  const beat = (cfg: Config, r: NodeReadings, now: number) =>
    nodeHeartbeatFor(cfg, r, () => undefined, now, times.at)!;
  const first = beat(config("/data"), readings, t0);
  assert.equal(first.machine_effective_at, "2026-12-28T10:00:00Z");
  assert.equal(first.settings_effective_at, "2026-12-28T10:00:00Z");
  // Readings and paths are not the machine or the settings.
  const later = beat(
    config("/elsewhere"),
    { ...readings, memoryFree: 1, diskFree: 2, usedCores: 9 },
    t0 + 3600_000,
  );
  assert.equal(later.machine_effective_at, first.machine_effective_at);
  assert.equal(later.settings_effective_at, first.settings_effective_at);
  // A settings edit moves only settings_effective_at.
  const edited = beat(
    config("/data", { transformConcurrency: 4 }),
    readings,
    t0 + 7200_000,
  );
  assert.equal(edited.settings_effective_at, "2026-12-28T12:00:00Z");
  assert.equal(edited.machine_effective_at, first.machine_effective_at);
  // A hardware change moves only machine_effective_at.
  const upgraded = beat(
    config("/data", { transformConcurrency: 4 }),
    { ...readings, memoryTotal: readings.memoryTotal * 2 },
    t0 + 10800_000,
  );
  assert.equal(upgraded.machine_effective_at, "2026-12-28T13:00:00Z");
  assert.equal(upgraded.settings_effective_at, edited.settings_effective_at);
  assert.equal(upgraded.os, "darwin");
  assert.equal(upgraded.arch, "arm64");
  assert.equal(upgraded.cpu_model, "Apple M2 Ultra");
});

test("effective times survive a restart through their file", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "node-effective-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const file = join(dir, "node-heartbeat-effective.json");
  const t0 = Date.parse("2026-12-28T10:00:00Z");
  const before = effectiveTimes(file);
  await before.load();
  const at = nodeHeartbeatFor(
    config("/data"),
    readings,
    () => undefined,
    t0,
    before.at,
  )!;
  await before.save();
  const after = effectiveTimes(file);
  await after.load();
  const again = nodeHeartbeatFor(
    config("/data"),
    readings,
    () => undefined,
    t0 + 86_400_000,
    after.at,
  )!;
  assert.equal(again.machine_effective_at, at.machine_effective_at);
  assert.equal(again.settings_effective_at, at.settings_effective_at);
  assert.equal(isoSecond(t0 + 999), "2026-12-28T10:00:00Z");
});

test("blank or overlong machine facts are left out rather than refused", () => {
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
