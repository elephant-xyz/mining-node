// The node heartbeat: one beat per node every five minutes about the machine
// itself, apart from the per-county beats in heartbeat.ts. heartbeat-node-ingest
// stores it as mining_has_node_status (miner -> mining_node) in Persist. Like
// the county beats it runs outside Restate, so a failed beat never affects
// mining, and it carries counts and states only: never config text, paths,
// proxies or keys.
import { createHash } from "node:crypto";
import { readFile, readdir, statfs, writeFile } from "node:fs/promises";
import { join } from "node:path";
import {
  arch,
  availableParallelism,
  cpus,
  freemem,
  platform,
  totalmem,
} from "node:os";
import {
  garbageCollectionConfig,
  isSharedInputCounty,
  resolvePublishConcurrency,
  resolveTransformConcurrency,
  type Config,
} from "./config.ts";
import {
  DECIMAL_GB,
  evaluateDiskPressure,
  type DiskPressureLevel,
} from "./disk-pressure.ts";
import { HEARTBEAT_URL, publicIp, type Status } from "./heartbeat.ts";
import type { Issue } from "./heartbeat-issue.ts";
import { runningVersion } from "./updates.ts";

export const NODE_HEARTBEAT_URL = HEARTBEAT_URL + "/node";
export const NODE_BEAT_MS = 300000;
const NODE_ID = /^[a-z0-9][a-z0-9-]{0,62}$/;
const SEMVER = /^\d+\.\d+\.\d+$/;

export type NodeHeartbeat = {
  ip_address: string;
  node_id: string;
  status: Status;
  node_version: string;
  cli_version: string;
  cpu_cores: number;
  os?: string;
  arch?: string;
  cpu_model?: string;
  memory_total_bytes: number;
  memory_used_bytes: number;
  disk_total_bytes: number;
  disk_free_bytes: number;
  started_at?: string;
  update_version?: string;
  draining?: boolean;
  restate_up?: boolean;
  dashboard_enabled?: boolean;
  dashboard_version?: string;
  cpu_used_cores?: number;
  disk_level?: "NORMAL" | "LOW" | "CRITICAL";
  disk_low_at_bytes?: number;
  disk_stop_at_bytes?: number;
  transform_concurrency?: number;
  publish_concurrency?: number;
  counties_enabled_count?: number;
  machine_effective_at: string;
  settings_effective_at: string;
  issue?: Issue;
  issue_detail?: string;
  issue_severity?: "STOP" | "SLOW";
  issue_since?: string;
};

/** What the node measured, apart from what it reads from its config. */
export type NodeReadings = {
  ip: string;
  cliVersion: string;
  cores: number;
  os?: string;
  arch?: string;
  cpuModel?: string;
  usedCores?: number;
  memoryTotal: number;
  memoryFree: number;
  diskTotal: number;
  diskFree: number;
  /** The garbage collector's last verdict; worked out here when it has none. */
  diskLevel?: DiskPressureLevel;
  restateUp: boolean;
  startedAt: number;
  updateVersion?: string;
  draining?: boolean;
};

const iso = (ms: number) => new Date(ms).toISOString();

/** The fields Persist keeps on the node's mining_machine_configuration vertex: the machine. */
export const MACHINE_FIELDS = [
  "cpu_cores",
  "memory_total_bytes",
  "disk_total_bytes",
  "os",
  "arch",
  "cpu_model",
] as const;

/** The fields Persist keeps on the node's mining_node_settings vertex: the safe settings. */
export const SETTINGS_FIELDS = [
  "transform_concurrency",
  "publish_concurrency",
  "counties_enabled_count",
  "disk_low_at_bytes",
  "disk_stop_at_bytes",
  "dashboard_enabled",
] as const;

export type EffectiveKind = "machine" | "settings";

/** The values a beat sends for some fields, as one stable string: what effective_at follows. */
export function fieldsKey(
  beat: Partial<NodeHeartbeat>,
  fields: readonly (keyof NodeHeartbeat)[],
) {
  return createHash("sha256")
    .update(JSON.stringify(fields.map((f) => [f, beat[f] ?? null])))
    .digest("hex");
}

/** UTC to the second with Z, the form Persist's effective_at and reported_at use. */
export const isoSecond = (ms: number) =>
  new Date(Math.floor(ms / 1000) * 1000).toISOString().replace(".000Z", "Z");

const MAX_TEXT = { os: 64, arch: 64, cpu_model: 200 } as const;
const fact = (value: string | undefined, max: number) => {
  const text = value?.trim();
  return text && text.length <= max ? text : undefined;
};

/** The safe settings, and only those, as one stable string to hash. */
export function safeSettings(cfg: Config) {
  const owned = Object.entries(cfg.counties)
    .filter(([, c]) => c.owner === cfg.nodeId && c.enabled)
    .map(([name, c]) => ({
      name,
      groups: isSharedInputCounty(c) ? [...c.dataGroups].sort() : [c.dataGroup],
    }))
    .sort((a, b) => a.name.localeCompare(b.name));
  return {
    transformConcurrency: resolveTransformConcurrency(cfg.transformConcurrency),
    publishConcurrency: resolvePublishConcurrency(cfg.publishConcurrency),
    counties: owned,
  };
}

/** One node heartbeat, or null when the node cannot name itself. */
export function nodeHeartbeatFor(
  cfg: Config,
  r: NodeReadings,
  issueSince: (issue: Issue | undefined, now: number) => number | undefined,
  now = Date.now(),
  effectiveAt: (kind: EffectiveKind, key: string, now: number) => number = (
    _kind,
    _key,
    t,
  ) => t,
): NodeHeartbeat | null {
  if (!NODE_ID.test(cfg.nodeId) || !SEMVER.test(r.cliVersion)) return null;
  const pressure = garbageCollectionConfig(cfg).diskPressure;
  const level =
    r.diskLevel ??
    evaluateDiskPressure({
      availableBytes: r.diskFree,
      config: pressure,
      previouslyPaused: false,
    });
  const settings = safeSettings(cfg);
  // Only a stop is BLOCKED; low space slows mining and shows in disk_level.
  const issue: Issue | undefined = !r.restateUp
    ? "RESTATE_DOWN"
    : level === "critical"
      ? "DISK_FULL"
      : undefined;
  const beat: Omit<
    NodeHeartbeat,
    "machine_effective_at" | "settings_effective_at"
  > = {
    ip_address: r.ip,
    node_id: cfg.nodeId,
    status: issue ? "BLOCKED" : "RUNNING",
    node_version: runningVersion,
    cli_version: r.cliVersion,
    cpu_cores: r.cores,
    memory_total_bytes: r.memoryTotal,
    memory_used_bytes: Math.max(0, r.memoryTotal - r.memoryFree),
    disk_total_bytes: r.diskTotal,
    disk_free_bytes: r.diskFree,
    started_at: iso(r.startedAt),
    restate_up: r.restateUp,
    dashboard_enabled: cfg.dashboard !== false,
    disk_level:
      level === "normal" ? "NORMAL" : level === "low" ? "LOW" : "CRITICAL",
    disk_low_at_bytes: Math.round(pressure.lowWatermarkGB * DECIMAL_GB),
    disk_stop_at_bytes: Math.round(pressure.criticalWatermarkGB * DECIMAL_GB),
    counties_enabled_count: settings.counties.length,
  };
  const os = fact(r.os, MAX_TEXT.os);
  if (os) beat.os = os;
  const machine = fact(r.arch, MAX_TEXT.arch);
  if (machine) beat.arch = machine;
  const model = fact(r.cpuModel, MAX_TEXT.cpu_model);
  if (model) beat.cpu_model = model;
  if (r.usedCores !== undefined)
    beat.cpu_used_cores = Math.round(r.usedCores * 100) / 100;
  if (settings.transformConcurrency !== null)
    beat.transform_concurrency = settings.transformConcurrency;
  if (settings.publishConcurrency !== null)
    beat.publish_concurrency = settings.publishConcurrency;
  if (r.updateVersion && SEMVER.test(r.updateVersion))
    beat.update_version = r.updateVersion;
  if (r.draining !== undefined) beat.draining = r.draining;
  if (issue) {
    beat.issue = issue;
    beat.issue_detail =
      issue === "RESTATE_DOWN"
        ? "Restate does not answer"
        : "Mining is paused because the disk is full";
    beat.issue_severity = "STOP";
    const since = issueSince(issue, now);
    if (since !== undefined) beat.issue_since = iso(since);
  }
  return {
    ...beat,
    machine_effective_at: isoSecond(
      effectiveAt("machine", fieldsKey(beat, MACHINE_FIELDS), now),
    ),
    settings_effective_at: isoSecond(
      effectiveAt("settings", fieldsKey(beat, SETTINGS_FIELDS), now),
    ),
  };
}

type Effective = { key: string; at: number };
type EffectiveState = Partial<Record<EffectiveKind, Effective>>;

/**
 * Since when the node's machine and settings are what they are: the first time this node saw each, kept in a small
 * file beside its data so a restart alone does not make a new effective_at (nor a new edge in Persist). The file holds
 * hashes and times only.
 */
export function effectiveTimes(file: string) {
  let state: EffectiveState | undefined;
  let dirty = false;
  return {
    async load() {
      if (state) return;
      try {
        state = JSON.parse(await readFile(file, "utf8")) as EffectiveState;
      } catch {
        state = {};
      }
    },
    at(kind: EffectiveKind, key: string, now: number) {
      state ??= {};
      const known = state[kind];
      if (known && known.key === key && Number.isFinite(known.at))
        return known.at;
      state[kind] = { key, at: now };
      dirty = true;
      return now;
    },
    async save() {
      if (!dirty || !state) return;
      dirty = false;
      await writeFile(file, JSON.stringify(state)).catch(() => {
        dirty = true;
      });
    },
  };
}

/** The newest elephant-cli this node installed, from its release caches. */
export async function installedCliVersion(dirs: string[]) {
  let best: number[] | undefined;
  for (const dir of dirs) {
    const entries = await readdir(dir).catch(() => [] as string[]);
    for (const entry of entries) {
      const m = /^(\d+)\.(\d+)\.(\d+)-[a-f0-9]{64}$/.exec(entry);
      if (!m) continue;
      const v = m.slice(1).map(Number);
      const i = best ? v.findIndex((n, j) => n !== best![j]) : 0;
      if (!best || (i >= 0 && v[i] > best[i])) best = v;
    }
  }
  return best?.join(".");
}

type CpuTimes = { busy: number; total: number };
function cpuTimes(): CpuTimes {
  let busy = 0;
  let total = 0;
  for (const { times } of cpus()) {
    const all = times.user + times.nice + times.sys + times.idle + times.irq;
    busy += all - times.idle;
    total += all;
  }
  return { busy, total };
}

type FleetStatus = {
  update?: { version?: string };
  draining?: boolean;
} | null;
type CollectorStatus = { diskPressure?: { level?: DiskPressureLevel } } | null;

export function nodeHeartbeats(
  ingress: string,
  load: () => Promise<Config>,
  send: typeof fetch = fetch,
  detect = publicIp(send),
  cliDirs = ["data/publish/.elephant-cli", "data/.elephant-cli"],
) {
  let last = 0;
  // A heartbeat-node-ingest that does not exist yet answers 4xx: wait an hour.
  let offUntil = 0;
  let previous: CpuTimes | undefined;
  const since = new Map<string, number>();
  const issueSince = (issue: Issue | undefined, now: number) => {
    for (const key of since.keys()) if (key !== issue) since.delete(key);
    if (!issue) return undefined;
    if (!since.has(issue)) since.set(issue, now);
    return since.get(issue);
  };
  const startedAt = Date.now() - process.uptime() * 1000;
  let effective: ReturnType<typeof effectiveTimes> | undefined;

  // Restate answers every ingress request, even one it refuses: any answer
  // means it is up.
  async function ask<T>(path: string) {
    try {
      const res = await send(ingress + path, {
        method: "POST",
        signal: AbortSignal.timeout(10000),
      });
      return { up: true, value: res.ok ? ((await res.json()) as T) : null };
    } catch {
      return { up: false, value: null };
    }
  }

  /** Sends a node heartbeat when one is due; returns its HTTP status. */
  return async function nodeBeat(now = Date.now()) {
    if (now - last < NODE_BEAT_MS || now < offUntil) return undefined;
    const cfg = await load();
    const hb = cfg.heartbeat;
    if (!hb) return undefined;
    const ip = hb.ipAddress ?? (await detect());
    const cliVersion = await installedCliVersion(cliDirs);
    if (!ip || !cliVersion) return undefined;
    const [disk, fleet, collector] = await Promise.all([
      statfs(cfg.storage.root),
      ask<FleetStatus>("/HarvestFleet/" + cfg.nodeId + "/status"),
      ask<CollectorStatus>("/GarbageCollector/" + cfg.nodeId + "/status"),
    ]);
    const times = cpuTimes();
    const cores = availableParallelism();
    const usedCores =
      previous && times.total > previous.total
        ? ((times.busy - previous.busy) / (times.total - previous.total)) *
          cores
        : undefined;
    previous = times;
    effective ??= effectiveTimes(
      join(cfg.storage.root, "node-heartbeat-effective.json"),
    );
    await effective.load();
    const beat = nodeHeartbeatFor(
      cfg,
      {
        ip,
        cliVersion,
        cores,
        os: platform(),
        arch: arch(),
        cpuModel: cpus()[0]?.model,
        usedCores,
        memoryTotal: totalmem(),
        memoryFree: freemem(),
        diskTotal: disk.blocks * disk.bsize,
        diskFree: disk.bavail * disk.bsize,
        diskLevel: collector.value?.diskPressure?.level,
        restateUp: fleet.up,
        startedAt,
        updateVersion: fleet.value?.update?.version,
        draining: fleet.value?.draining,
      },
      issueSince,
      now,
      effective.at,
    );
    if (!beat) return undefined;
    await effective.save();
    last = now;
    try {
      const res = await send(NODE_HEARTBEAT_URL, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ input: beat }),
        signal: AbortSignal.timeout(30000),
      });
      if (res.status >= 400 && res.status < 500) {
        offUntil = now + 3600000;
        console.warn("Node heartbeat refused", res.status);
      }
      return res.status;
    } catch (e) {
      console.warn("Node heartbeat failed", String(e));
      return undefined;
    }
  };
}
