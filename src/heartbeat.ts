import { createHash } from "node:crypto";
import { join } from "node:path";
import { effectiveTimes, isoSecond } from "./effective-times.ts";
import { count, eq, sql } from "drizzle-orm";
import { day } from "./schedule.ts";
import { recordDays, uploadedRecords } from "./cli-publish.ts";
import { paths } from "./publish-run.ts";
import { readAside, type CountyDb, type CountyDbs } from "./county-db.ts";
import { datasets, sources, steps } from "./county-schema.ts";
import { canonicalCounty, countyFips } from "./fips.ts";
import { mergeLog } from "./merge-log.ts";
import { groupKey } from "./mortgage-publish.ts";
import {
  isSharedInputCounty,
  resolveSourceConfig,
  type Config,
  type SharedInputCountyConfig,
} from "./config.ts";
import {
  planFingerprint,
  sourceWorkerKey,
  type CountyPlan,
  type PinnedCountyPlan,
} from "./county-plan.ts";
import {
  datasetTrackerKey,
  transformConsumerId,
  type AssemblyStatus,
  type ConsumerStatus,
  type DatasetTrackerStatus,
} from "./input-state.ts";
import {
  transformWorkerKey,
  type AssemblyJobState,
  type TransformWorkerStatus,
} from "./dataset-dispatch.ts";
import type { SourceWorkerStatus } from "./source-worker.ts";
import {
  countRedone,
  sharedPublisherKey,
  type SharedPublisherStatus,
} from "./shared-publisher.ts";
import type { PublisherStatus } from "./mortgage-publisher.ts";
import {
  recordFailures,
  type Stage,
  type WorkerStatus,
} from "./mining-worker.ts";
import { runningVersion } from "./updates.ts";
import {
  issueLogs,
  needsLog,
  pickIssue,
  type Issue,
  type Reason,
  type Reasons,
} from "./heartbeat-issue.ts";

// Heartbeats run on their own timer, outside Restate, so a failed heartbeat
// never affects mining. The endpoint is public and needs no key.
export const HEARTBEAT_URL =
  "https://soofi-safavi.account.prismteam.ai/elephant/heartbeat";
export type Status = "RUNNING" | "BLOCKED" | "STOPPED" | "COMPLETED";
type CountStage = {
  status: Status;
  progress_type: "COUNT";
  expected_count: number;
  done_count: number;
};
type DateStage = {
  status: Status;
  progress_type: "DATE";
  target_date: string;
  done_date?: string;
};
export type Heartbeat = {
  ip_address: string;
  data_group: string; // the county input's dataGroup in snake_case, e.g. sales_history
  source: string;
  county: string;
  status: Status;
  stages?: {
    prepare?: DateStage | CountStage;
    transform?: CountStage | DateStage;
    upload?: CountStage | DateStage;
    publish?: CountStage | DateStage;
  };
  // Why the status is BLOCKED, for the earliest BLOCKED stage (model#156).
  issue?: Issue;
  issue_detail?: string;
  // ipfs://<cid> of the redacted log on this node's own IPFS node.
  issue_log_uri?: string;
  node_version?: string;
  cli_version?: string;
} & Partial<StreamDetail>;
// Heartbeat v2 (prismteam-ai/model feat/heartbeat-v2): what the dashboard
// shows about one stream, as counts, states and times only.
export type StreamDetail = {
  node_id: string;
  skipped_count: number;
  rejected_count: number;
  waiting_count: number;
  retrying_count: number;
  active_count: number;
  upstream_count: number;
  per_minute: number;
  eta_at: string;
  paused_until: string;
  failed_dates_count: number;
  concurrency: number;
  gap_ms: number;
  daily_cap: number;
  requests_today: number;
  publish_phase: PublishPhase;
  publish_dry_run: boolean;
  publish_pr_url: string;
  publish_pr_number: number;
  publish_next_at: string;
  publish_attempt: number;
  publish_last_at: string;
  issue_severity: "STOP" | "SLOW";
  issue_since: string;
  issue_retry_at: string;
  issue_count: number;
  /** When the stream's settings (concurrency, gap_ms, daily_cap, publish_dry_run) took effect: the same until they change. */
  settings_effective_at: string;
};
export type PublishPhase =
  | "IDLE"
  | "READING"
  | "BUILDING"
  | "REVIEW"
  | "FAILED"
  | "BLOCKED";
// A county stream's settings, stored in Persist as a mining_source_settings vertex.
const STREAM_SETTINGS = [
  "concurrency",
  "gap_ms",
  "daily_cap",
  "publish_dry_run",
] as const;
// Fields heartbeat-ingest accepts only since heartbeat v2.
export const V2_FIELDS: (keyof StreamDetail)[] = [
  "node_id",
  "skipped_count",
  "rejected_count",
  "waiting_count",
  "retrying_count",
  "active_count",
  "upstream_count",
  "per_minute",
  "eta_at",
  "paused_until",
  "failed_dates_count",
  "concurrency",
  "gap_ms",
  "daily_cap",
  "requests_today",
  "publish_phase",
  "publish_dry_run",
  "publish_pr_url",
  "publish_pr_number",
  "publish_next_at",
  "publish_attempt",
  "publish_last_at",
  "issue_severity",
  "issue_since",
  "issue_retry_at",
  "issue_count",
  "settings_effective_at",
];
const iso = (ms: number) => new Date(ms).toISOString();
// The shared publisher's stage as one of the lexicon's publish phases.
export function publishPhase(
  stage: SharedPublisherStatus["stage"],
  proposed: boolean,
): PublishPhase {
  if (stage === "ingesting") return "READING";
  if (stage === "building") return "BUILDING";
  if (stage === "failed") return "FAILED";
  if (stage === "blocked") return "BLOCKED";
  return proposed ? "REVIEW" : "IDLE";
}
// Persist keeps one status per miner, data group and source. Counties can share
// a host, such as services1.arcgis.com, so a host alone let them overwrite each
// other. The query names the county; the site is never asked for this address.
const sourceUrl = (host: string, fips: string) =>
  "https://" + host + "/?fips=" + fips;

// Fields heartbeat-ingest accepts only since it took model#156.
const NEW_FIELDS = [
  "issue",
  "issue_detail",
  "issue_log_uri",
  "node_version",
  "cli_version",
] as const;

// What each beat builder learned about why a stage is held, kept beside the
// beat so it is never sent as a field of its own.
const reasonsOf = new WeakMap<Heartbeat, Reasons>();
const cliOf = new WeakMap<Heartbeat, string>();
// When a held stage is tried again, and how many records hold it.
const retryOf = new WeakMap<
  Heartbeat,
  Partial<Record<keyof Reasons, number>>
>();
const heldOf = new WeakMap<Heartbeat, Partial<Record<keyof Reasons, number>>>();
function note(beat: Heartbeat, stage: keyof Reasons, reason: Reason) {
  const r = reasonsOf.get(beat) ?? {};
  r[stage] ??= reason;
  reasonsOf.set(beat, r);
}
// A fleet error can quote config or plan text, so send a fixed line, never it.
function fleetReason(state: string | undefined): Reason {
  if (state === "disk-pressure") return { issue: "DISK_FULL" };
  if (state?.startsWith("plan error:") || state?.startsWith("config error:"))
    return {
      issue: "CONFIG_MISSING",
      text: "The county's plan or configuration has an error",
    };
  if (state === "owner mismatch")
    return {
      issue: "CONFIG_MISSING",
      text: "The county is assigned to another node",
    };
  if (state === "assignment error")
    return {
      issue: "CONFIG_MISSING",
      text: "The county's assignment could not be read",
    };
  return { issue: "UNKNOWN", text: "The node holds this county" };
}
export function reasonsFor(beat: Heartbeat): Reasons {
  return reasonsOf.get(beat) ?? {};
}
const DAY = 86400000;
type Merge = { pages: number; merged: number } | null;
type County = Config["counties"][string];
type Progress = {
  blockedUntil?: number;
  cursor?: string;
  recent?: unknown;
} | null;
type Counts = {
  delayed: number;
  recent: number;
  history: number;
  recovery: number;
} | null;

function countStage(expected: number, done = 0, status?: Status): CountStage {
  return {
    status: status ?? (done >= expected ? "COMPLETED" : "RUNNING"),
    progress_type: "COUNT",
    expected_count: expected,
    done_count: Math.min(done, expected),
  };
}

const midnight = (date: string) => date + "T00:00:00Z";

type Days = Awaited<ReturnType<typeof recordDays>>;

// The oldest day back to which every record has finished a stage: walk back
// from the newest prepared day and stop before the first day with a record
// that has not. Never older than prepare's own coverage, `from`.
function covered(
  days: Days["days"],
  from: string,
  finished: (name: string) => boolean,
) {
  const dates = Object.keys(days)
    .filter((date) => date >= from)
    .sort()
    .reverse();
  const open = dates.find((date) =>
    days[date].records.some((name) => !finished(name)),
  );
  if (!open) return from;
  // Nothing is finished when the newest day is still open.
  return open === dates[0] ? undefined : day(open, 1);
}

// One heartbeat for one county. The `prepare` stage reports how many saved page
// sets are merged into a PDF for counties that save page images; for every
// other county it reports discovery of the index (the backfill cursor walking
// back to `through`).
export function heartbeatFor(
  ipAddress: string,
  c: County,
  fleetState: string | undefined,
  progress: Progress,
  counts: Counts,
  now: number,
  merge: Merge = null,
  publish: PublisherStatus | null = null,
): Heartbeat | null {
  if (!c.fips || isSharedInputCounty(c)) return null;
  const queued = counts
    ? counts.recent + counts.history + counts.recovery + counts.delayed
    : 0;
  const backfillDone =
    !c.backfill || (!!progress?.cursor && progress.cursor < c.backfill.through);
  let status: Status;
  if (!c.enabled) status = "STOPPED";
  else if (
    fleetState === "challenge" ||
    fleetState === "cooldown" ||
    fleetState === "disk-pressure" ||
    (progress?.blockedUntil ?? 0) > now
  )
    status = "BLOCKED";
  else if (backfillDone && !queued && !progress?.recent && !c.recent)
    status = "COMPLETED";
  else status = "RUNNING";
  // A failed publish, or one waiting on a person for over a day, needs
  // attention whatever mining is doing.
  const publishing = c.enabled && c.publish?.enabled ? publish : null;
  if (
    publishing &&
    (publishing.stage === "failed" ||
      (publishing.stage === "blocked" &&
        now - (publishing.failingSince ?? now) > DAY))
  )
    status = "BLOCKED";
  const beat: Heartbeat = {
    ip_address: ipAddress,
    data_group: groupKey(c.dataGroup),
    source: sourceUrl(c.hosts[0], c.fips),
    county: c.fips,
    status,
  };
  if (c.enabled) {
    if (fleetState === "disk-pressure")
      note(beat, "node", { issue: "DISK_FULL" });
    if (fleetState === "challenge")
      note(beat, "prepare", { issue: "SOURCE_CHALLENGE" });
    if (fleetState === "cooldown" || (progress?.blockedUntil ?? 0) > now)
      note(beat, "prepare", { issue: "SOURCE_RATE_LIMITED" });
    if (publishing?.cliVersion) cliOf.set(beat, publishing.cliVersion);
    if (
      publishing &&
      (publishing.stage === "failed" || publishing.stage === "blocked")
    ) {
      const reason: Reason = {
        text: publishing.error ?? "publish " + publishing.stage,
        as: "publish",
      };
      note(beat, "transform", reason);
      note(beat, "upload", reason);
      note(beat, "publish", reason);
    }
  }
  if (merge) {
    beat.stages = {
      prepare: {
        // Not finished while any page set lacks its PDF, even once mining is.
        status:
          merge.merged >= merge.pages
            ? "COMPLETED"
            : status === "COMPLETED"
              ? "RUNNING"
              : status,
        progress_type: "COUNT",
        expected_count: merge.pages,
        done_count: merge.merged,
      },
    };
  } else if (c.backfill) {
    const prepare: DateStage = {
      status: backfillDone ? "COMPLETED" : status,
      progress_type: "DATE",
      target_date: midnight(c.backfill.through),
    };
    const reached = backfillDone ? c.backfill.through : progress?.cursor;
    if (reached && reached <= c.backfill.startFrom)
      prepare.done_date = midnight(reached);
    beat.stages = { prepare };
  }
  const progressed = publishing?.counts;
  if (publishing && progressed) {
    const stuck =
      publishing.stage === "failed" || publishing.stage === "blocked";
    const running = ["transform", "assemble"].includes(publishing.stage);
    const stage = (expected: number, done: number, off = false) =>
      countStage(
        expected,
        done,
        stuck ? "BLOCKED" : off ? "STOPPED" : running ? "RUNNING" : undefined,
      );
    const loans = progressed.loans ?? 0;
    const current =
      !!publishing.last && publishing.last.cid === publishing.lastBuild?.cid;
    // A dry run builds and checks but never uploads or opens a PR.
    const dry = !!c.publish?.dryRun;
    beat.stages = {
      ...beat.stages,
      transform: stage(progressed.documents, progressed.built),
      upload: stage(loans, progressed.uploaded ?? 0, dry),
      publish: stage(loans, current ? publishing.last!.loans : 0, dry),
    };
  }
  return beat;
}

const ipv4 =
  /^(25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)(\.(25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)){3}$/;

// The node's public IPv4 as an outside service sees it, rechecked hourly.
export function publicIp(
  send: typeof fetch = fetch,
  url = "https://checkip.amazonaws.com/",
  ttlMs = 3600000,
) {
  let ip: string | undefined;
  let at = 0;
  return async () => {
    if (ip && Date.now() - at < ttlMs) return ip;
    try {
      const res = await send(url, { signal: AbortSignal.timeout(10000) });
      const text = res.ok ? (await res.text()).trim() : "";
      if (ipv4.test(text)) [ip, at] = [text, Date.now()];
    } catch (e) {
      console.warn("Public IP lookup failed:", e);
    }
    return ip;
  };
}

type SiteStatus = {
  next?: number;
  challengedAt?: number;
  // The learned gap between request starts, and requests counted today.
  gap?: number;
  count?: number;
  day?: number;
} | null;

type FleetStatus = {
  counties?: Record<string, string>;
} | null;

export type BeatResult = {
  county: string;
  dataGroup?: string;
  status: Status;
  http: number;
};

function isFleetError(fleet: FleetStatus, name: string): boolean {
  const s = fleet?.counties?.[name];
  return (
    s !== undefined &&
    (s.startsWith("plan error:") ||
      s.startsWith("config error:") ||
      s === "disk-pressure" ||
      s === "owner mismatch" ||
      s === "assignment error")
  );
}

/** What happened to a county's records under its active config version. */
type RecordProgress = {
  /** Per transform: records in each status, and when the next retry is due. */
  transforms: Map<
    string,
    { counts: Partial<Record<ConsumerStatus, number>>; nextRetryAt: number }
  >;
  assemblies: Map<
    string,
    {
      ready: boolean;
      status?: AssemblyStatus | null;
      job: AssemblyJobState | null;
    }
  >;
  /** What each source saved last, for a worker that has not run since. */
  sources: Map<string, SourceWorkerStatus>;
};

async function recordProgress(
  db: CountyDb,
  plan: CountyPlan,
): Promise<RecordProgress> {
  const rows = (
    await readAside<[string, ConsumerStatus, number, number]>(
      db,
      db
        .select({
          consumerId: steps.consumerId,
          status: steps.status,
          count: count(),
          // A failed step without a time is due now.
          nextRetryAt: sql<number>`min(coalesce(${steps.nextRetryAt}, 0))`,
        })
        .from(steps)
        .where(eq(steps.configCommit, plan.configCommit))
        .groupBy(steps.consumerId, steps.status),
    )
  ).map(([consumerId, status, count, nextRetryAt]) => ({
    consumerId,
    status,
    count,
    nextRetryAt,
  }));
  const joined = db
    .select()
    .from(datasets)
    .where(eq(datasets.configCommit, plan.configCommit))
    .all();
  const saved = db
    .select()
    .from(sources)
    .where(eq(sources.configCommit, plan.configCommit))
    .all();
  return {
    sources: new Map(saved.map((s) => [s.sourceId, s.progress])),
    transforms: new Map(
      Object.entries(plan.transforms).map(([id, { dataset }]) => {
        const own = rows.filter(
          (row) => row.consumerId === transformConsumerId(dataset, id),
        );
        return [
          id,
          {
            counts: Object.fromEntries(own.map((r) => [r.status, r.count])),
            nextRetryAt:
              own.find((r) => r.status === "failed")?.nextRetryAt ?? 0,
          },
        ];
      }),
    ),
    assemblies: new Map(
      joined.map((d) => [
        d.datasetId,
        {
          ready: d.sources.every((id) => Object.hasOwn(d.completedSources, id)),
          status: d.status,
          job: d.job,
        },
      ]),
    ),
  };
}

async function fetchMap<K, V>(
  keys: readonly K[],
  readValue: (key: K) => Promise<V>,
): Promise<Map<K, V>> {
  return new Map(
    await Promise.all(
      keys.map(async (key): Promise<[K, V]> => [key, await readValue(key)]),
    ),
  );
}

export function heartbeats(
  ingress: string,
  load: () => Promise<Config>,
  countyDbs: Pick<CountyDbs, "migrated" | "get">,
  send: typeof fetch = fetch,
  detect = publicIp(send),
  merges = mergeLog("data/merge"),
  uploads = uploadedRecords,
  coverage = recordDays,
  logs: ReturnType<typeof issueLogs> = issueLogs({ send }),
) {
  // Until heartbeat-ingest takes the model#156 fields it refuses a beat that
  // carries them with a 400. Then send the old format for an hour.
  let oldFormatUntil = 0;
  // Until it takes the heartbeat v2 fields, the same for those.
  let v1FormatUntil = 0;
  // A county (or shared publication group) disabled since the last beat gets
  // one STOPPED, then silence.
  const stopped = new Set<string>();
  const lastSource = new Map<string, string>();
  // What each shared publisher last told about its uploads and publications.
  const lastPublished = new Map<
    string,
    Pick<NonNullable<Heartbeat["stages"]>, "upload" | "publish">
  >();
  // Each group's transformed count at its last beat, for records a minute.
  const lastDone = new Map<string, { done: number; at: number }>();
  // When each stream's current issue was first sent.
  const issueSince = new Map<string, { issue: string; at: number }>();
  /** The answer, or undefined if there was none in time. */
  async function ask<T>(
    path: string,
    body?: unknown,
  ): Promise<T | null | undefined> {
    try {
      const res = await send(ingress + path, {
        method: "POST",
        ...(body !== undefined && {
          headers: { "content-type": "application/json" },
          body: JSON.stringify(body),
        }),
        signal: AbortSignal.timeout(10000),
      });
      return res.ok ? ((await res.json()) as T) : undefined;
    } catch {
      return undefined;
    }
  }
  async function read<T>(path: string, body?: unknown): Promise<T | null> {
    return (await ask<T>(path, body)) ?? null;
  }
  // Until a county's progress has been moved into its database, the previous
  // release's stores hold its last state. Null when they cannot tell.
  async function oldRecordProgress(
    plan: CountyPlan,
  ): Promise<RecordProgress | null> {
    const datasetKey = (id: string) =>
      datasetTrackerKey(plan.fips, id, plan.configCommit) + "/status";
    const datasetIds = Object.keys(plan.datasets);
    const [trackers, jobs, workers] = await Promise.all([
      fetchMap(datasetIds, (id) =>
        read<DatasetTrackerStatus>("/DatasetTracker/" + datasetKey(id)),
      ),
      fetchMap(
        datasetIds.filter((id) => plan.datasets[id].assemble),
        (id) => read<AssemblyJobState>("/DatasetAssembler/" + datasetKey(id)),
      ),
      fetchMap(Object.keys(plan.transforms), (id) =>
        read<TransformWorkerStatus>(
          "/TransformWorker/" +
            transformWorkerKey(
              plan.fips,
              plan.transforms[id].dataset,
              id,
              plan.configCommit,
            ) +
            "/status",
        ),
      ),
    ]);
    if ([...trackers.values()].includes(null)) return null;
    return {
      sources: new Map(),
      transforms: new Map(
        Object.entries(plan.transforms).map(([id, { dataset }]) => [
          id,
          {
            counts: trackers.get(dataset)!.counts.transforms[id] ?? {},
            nextRetryAt: workers.get(id)?.nextRetryAt ?? 0,
          },
        ]),
      ),
      assemblies: new Map(
        [...jobs].map(([id, job]) => {
          const tracker = trackers.get(id)!;
          return [
            id,
            {
              ready: tracker.assemblyReady,
              status: tracker.assembly?.status,
              job,
            },
          ];
        }),
      ),
    };
  }
  async function archiveBeat(
    ip: string,
    name: string,
    c: County,
    state?: string,
  ) {
    const [progress, counts, merge, publish] = await Promise.all([
      c.enabled ? read<Progress>("/HarvestCounty/" + name + "/status") : null,
      c.enabled ? read<Counts>("/DocumentLedger/" + name + "/status") : null,
      c.prepare ? null : merges.progress(name).catch(() => null),
      c.enabled && c.publish?.enabled
        ? read<PublisherStatus>("/MortgagePublisher/" + name + "/status")
        : null,
    ]);
    return heartbeatFor(
      ip,
      c,
      state,
      progress,
      counts,
      Date.now(),
      merge,
      publish,
    );
  }
  async function workerBeat(
    ip: string,
    name: string,
    c: County,
    fleetState?: string,
  ) {
    const worker = (stage: Stage) =>
      read<WorkerStatus>("/MiningWorker/" + name + "-" + stage + "/status");
    const [prepare, transform, publish] = await Promise.all([
      worker("prepare"),
      c.prepare?.transform ? worker("transform") : null,
      c.publish?.enabled ? worker("publish") : null,
    ]);
    const now = Date.now();
    const beat = heartbeatFor(
      ip,
      c,
      fleetState,
      c.prepare?.list ? null : prepare,
      null,
      now,
    );
    if (!beat) return null;
    const expected = c.prepare?.list ? (prepare?.expected ?? 0) : undefined;
    // Failed records leave the worker running; only a stop blocks a stage.
    const blocked = (w: WorkerStatus | null) =>
      (!!w?.error && w.error !== recordFailures) ||
      (w?.blockedUntil ?? 0) > now;
    const status = (w: WorkerStatus | null) =>
      blocked(w)
        ? "BLOCKED"
        : !w || w.running || expected === 0
          ? "RUNNING"
          : undefined;
    // Transform and publication cover the county archive, which keeps rows
    // from earlier lists. Credit only work beyond those historical records.
    const inList = (count = 0) =>
      Math.max(0, count - (c.prepare?.list ? (prepare?.outsideList ?? 0) : 0));
    const validated = inList(transform?.validated);
    const stages = (beat.stages ??= {});
    if (expected !== undefined)
      stages.prepare = countStage(expected, prepare?.prepared, status(prepare));
    else if (!c.backfill && c.recent) {
      // The worker walks backwards. "through" is the first open day and
      // "to" is still in progress, so only later closed days are done.
      const recent = prepare?.recent;
      const last = prepare?.lastRecent;
      const today = new Date(now).toLocaleDateString("sv-SE", {
        timeZone: c.recent.timeZone,
      });
      const done = recent ? day(recent.to, 1) : last && day(last, -1);
      stages.prepare = {
        progress_type: "DATE",
        status: !recent && last ? "COMPLETED" : "RUNNING",
        target_date: midnight(
          recent?.from ?? done ?? day(today, -c.recent.lookbackDays),
        ),
      };
      if (done && (!recent || done < recent.through))
        stages.prepare.done_date = midnight(done);
    }
    if (stages.prepare && (blocked(prepare) || beat.status === "BLOCKED"))
      stages.prepare.status = "BLOCKED";
    if (c.prepare?.transform)
      stages.transform = countStage(
        expected ?? Math.max(prepare?.prepared ?? 0, transform?.prepared ?? 0),
        validated,
        status(transform),
      );
    if (c.publish?.enabled) {
      const state = c.publish.dryRun ? "STOPPED" : status(publish);
      const published = inList(publish?.published);
      stages.publish = countStage(expected ?? validated, published, state);
      // Both uploads finish before the proposal. Only look up the durable
      // count while the worker is busy or failed between those steps.
      let uploaded = published;
      if (!c.publish.dryRun && (publish?.running || blocked(publish))) {
        const { work } = paths("data", { ...c, county: name });
        uploaded = Math.max(
          published,
          inList(await uploads(work).catch(() => 0)),
        );
      }
      stages.upload = countStage(
        expected ?? validated,
        uploaded,
        state !== "STOPPED" &&
          expected !== 0 &&
          uploaded > 0 &&
          uploaded >= validated
          ? undefined
          : state,
      );
    }
    // A date backfill has no total to count against: report how far back
    // each later stage has finished, the way prepare does.
    const start = stages.prepare;
    if (c.backfill && !c.prepare?.list && start?.progress_type === "DATE") {
      const { prepareRoot, work } = paths("data", { ...c, county: name });
      const found = await coverage(prepareRoot, work).catch(() => null);
      const failed = new Set(
        Object.values(found?.days ?? {}).flatMap((d) => d.failed),
      );
      const validated = new Set(
        Object.values(found?.days ?? {}).flatMap((d) => d.validated),
      );
      const uploaded = new Set(found?.uploaded);
      const published = new Set(found?.published);
      const checks = {
        transform: (n: string) => validated.has(n) || failed.has(n),
        upload: (n: string) => uploaded.has(n) || failed.has(n),
        publish: (n: string) => published.has(n) || failed.has(n),
      };
      for (const key of ["transform", "upload", "publish"] as const) {
        const s = stages[key];
        if (!s) continue;
        const done =
          found && start.done_date
            ? covered(found.days, start.done_date.slice(0, 10), checks[key])
            : undefined;
        // COMPLETED needs the whole range covered, not only matching counts.
        const reached = !!done && midnight(done) <= start.target_date;
        const status =
          s.status === "COMPLETED" && !reached ? "RUNNING" : s.status;
        stages[key] = {
          status,
          progress_type: "DATE",
          target_date: start.target_date,
          ...(done && s.status !== "STOPPED"
            ? { done_date: midnight(done) }
            : {}),
        };
      }
    }
    for (const [stage, w] of [
      ["prepare", prepare],
      ["transform", transform],
      ["publish", publish],
    ] as const) {
      if (!w || !blocked(w)) continue;
      const reason: Reason =
        w.error && w.error !== recordFailures
          ? { text: w.error }
          : stage === "prepare"
            ? { issue: "SOURCE_RATE_LIMITED" }
            : { text: stage + " is waiting to retry" };
      note(beat, stage, reason);
      if (stage === "publish") note(beat, "upload", reason);
    }
    if ([prepare, transform, publish].some(blocked)) beat.status = "BLOCKED";
    else if (
      beat.status === "COMPLETED" &&
      Object.values(stages).some((s) => s.status === "RUNNING")
    )
      beat.status = "RUNNING";
    return beat;
  }
  async function sharedBeats(
    ip: string,
    nodeId: string,
    name: string,
    c: SharedInputCountyConfig,
    fleet: FleetStatus,
  ): Promise<{ group: string; body: Heartbeat }[]> {
    let canonical: ReturnType<typeof canonicalCounty>;
    try {
      canonical = canonicalCounty(name, c);
    } catch {
      return [];
    }
    const stopKeyFor = (group: string) => `${name}\0${groupKey(group)}`;
    const fallbackSource = sourceUrl(c.hosts[0], canonical.fips);
    const makeBeat = (
      group: string,
      status: Status,
      source = fallbackSource,
      stages?: Heartbeat["stages"],
    ): { group: string; body: Heartbeat } => ({
      group,
      body: {
        ip_address: ip,
        data_group: groupKey(group),
        source,
        county: canonical.fips,
        status,
        ...(stages && { stages }),
      },
    });
    if (!c.enabled) {
      return c.dataGroups
        .filter((group) => !stopped.has(stopKeyFor(group)))
        .map((group) =>
          makeBeat(group, "STOPPED", lastSource.get(stopKeyFor(group))),
        );
    }

    const fleetErr = isFleetError(fleet, name);
    const expectedFingerprint = planFingerprint(name, c);
    const pinned = await read<PinnedCountyPlan>(
      "/HarvestFleet/" + nodeId + "/pinnedPlan",
      name,
    );
    const plan =
      pinned?.plan && pinned.fingerprint === expectedFingerprint
        ? pinned.plan
        : null;

    const fleetText = fleet?.counties?.[name];
    const withoutStages = (
      blocked = fleetErr,
      reason: Reason = fleetReason(fleetText),
    ) =>
      c.dataGroups.map((group) => {
        const beat = makeBeat(group, blocked ? "BLOCKED" : "RUNNING");
        if (blocked) note(beat.body, "node", reason);
        return beat;
      });
    if (!plan) return withoutStages();

    let db: CountyDb | undefined;
    let progress: RecordProgress | null;
    try {
      if (countyDbs.migrated(plan.fips)) db = countyDbs.get(plan.fips);
      progress = await (db
        ? recordProgress(db, plan)
        : oldRecordProgress(plan));
    } catch (e) {
      console.warn("Cannot read the database of", name, String(e));
      return withoutStages(true, {
        issue: "UNKNOWN",
        text: "Cannot read the county database: " + String(e),
      });
    }
    // Zeros would look like lost work.
    if (!progress) return withoutStages();

    const now = Date.now();
    const sourceIds = Object.keys(plan.sources);
    const resolvedSources = new Map(
      sourceIds.map((id) => [id, resolveSourceConfig(c, id)]),
    );
    const uniqueSites = [
      ...new Set(sourceIds.map((id) => resolvedSources.get(id)!.site)),
    ];
    const uniqueProviderGroups = [
      ...new Set(
        sourceIds
          .map((id) => resolvedSources.get(id)!.pacing.group?.name)
          .filter((g): g is string => g !== undefined),
      ),
    ];
    const [sourceMap, siteMap, providerMap, publisherMap] = await Promise.all([
      fetchMap(sourceIds, (sourceId) =>
        read<SourceWorkerStatus>(
          "/SourceWorker/" + sourceWorkerKey(name, sourceId) + "/status",
        ),
      ),
      fetchMap(uniqueSites, (site) =>
        read<SiteStatus>("/SitePacer/" + site + "/status"),
      ),
      fetchMap(uniqueProviderGroups, (groupName) =>
        read<number>("/ProviderPacer/" + groupName + "/status"),
      ),
      fetchMap(c.publish?.enabled ? c.dataGroups : [], (group) =>
        ask<SharedPublisherStatus>(
          "/SharedPublisher/" +
            sharedPublisherKey(plan.fips, group) +
            "/status",
        ),
      ),
    ]);

    const validSource = (sourceId: string): SourceWorkerStatus | null => {
      const raw = sourceMap.get(sourceId) ?? null;
      return raw?.configCommit === plan.configCommit
        ? raw
        : (progress.sources.get(sourceId) ?? null);
    };
    if (!db && !sourceIds.every(validSource)) return withoutStages();

    const out: { group: string; body: Heartbeat }[] = [];
    for (const group of c.dataGroups) {
      const groupTransforms = plan.publications[group];
      const groupDatasets = [
        ...new Set(groupTransforms.map((tid) => plan.transforms[tid].dataset)),
      ];
      const groupSources = [
        ...new Set(groupDatasets.flatMap((did) => plan.datasets[did].sources)),
      ];

      const reasons: Reasons = {};
      if (fleetErr) reasons.node = fleetReason(fleetText);
      let prepareExpected = 0;
      let prepareDone = 0;
      let prepareBlocked = false;
      let allDateSources = true;
      let hasRecurring = false;
      const dateTargets: string[] = [];
      const dateDones: (string | undefined)[] = [];
      const sourceDoneById = new Map<string, boolean>();
      const detail: Partial<StreamDetail> = {};
      let pausedUntil = 0;
      let failedDates = 0;

      for (const sourceId of groupSources) {
        const resolved = resolvedSources.get(sourceId)!;
        const planned = plan.sources[sourceId];
        const sw = validSource(sourceId);
        const site = siteMap.get(resolved.site);
        const providerNext = resolved.pacing.group
          ? (providerMap.get(resolved.pacing.group.name) ?? 0)
          : 0;
        const challenged =
          site?.challengedAt !== undefined &&
          site.challengedAt >= resolved.pacing.clearChallenge;
        const cooldown = Math.max(site?.next ?? 0, providerNext) - now > 15000;
        const swBlocked =
          challenged ||
          cooldown ||
          !!sw?.error ||
          (sw?.blockedUntil ?? 0) > now;
        if (swBlocked) {
          prepareBlocked = true;
          reasons.prepare ??= challenged
            ? { issue: "SOURCE_CHALLENGE" }
            : sw?.error
              ? { text: sw.error }
              : { issue: "SOURCE_RATE_LIMITED" };
        }

        const isDateSource = planned.mode === "list" && !resolved.list;
        if (!isDateSource) allDateSources = false;
        pausedUntil = Math.max(
          pausedUntil,
          sw?.blockedUntil ?? 0,
          site?.next ?? 0,
          providerNext,
        );
        if (isDateSource) failedDates += sw?.retries?.length ?? 0;
        // The pace of the source the beat is named after.
        if (sourceId === groupSources[0]) {
          detail.concurrency = resolved.pacing.concurrency;
          if (site?.gap !== undefined) detail.gap_ms = Math.round(site.gap);
          if (resolved.pacing.dailyCap !== undefined) {
            detail.daily_cap = resolved.pacing.dailyCap;
            if (site?.day === Math.floor(now / DAY))
              detail.requests_today = site.count ?? 0;
          }
        }
        if (resolved.recent) hasRecurring = true;

        const idle = !!sw && !swBlocked && !sw.running && !sw.retries?.length;
        let sourceDone = false;
        if (isDateSource) {
          const prepared = sw?.prepared ?? 0;
          prepareExpected += prepared;
          prepareDone += prepared;

          const passMatch =
            !resolved.backfill || sw?.pass === resolved.backfill.pass;
          const backfillDone =
            !resolved.backfill ||
            (passMatch &&
              !!sw?.cursor &&
              sw.cursor < resolved.backfill.through);
          const recentDone =
            !resolved.recent ||
            (resolved.backfill ? !sw?.recent : !sw?.recent && !!sw?.lastRecent);
          sourceDone = idle && backfillDone && recentDone;

          if (resolved.backfill) {
            dateTargets.push(resolved.backfill.through);
            const reached = backfillDone
              ? resolved.backfill.through
              : passMatch
                ? sw?.cursor
                : undefined;
            dateDones.push(
              reached && reached <= resolved.backfill.startFrom
                ? reached
                : undefined,
            );
          } else if (resolved.recent) {
            const recent = sw?.recent;
            const last = sw?.lastRecent;
            const today = new Date(now).toLocaleDateString("sv-SE", {
              timeZone: resolved.recent.timeZone,
            });
            const done = recent ? day(recent.to, 1) : last && day(last, -1);
            dateTargets.push(
              recent?.from ?? done ?? day(today, -resolved.recent.lookbackDays),
            );
            dateDones.push(
              done && (!recent || done < recent.through) ? done : undefined,
            );
          }
        } else {
          const isStaticBulk = planned.mode === "bulk" && !resolved.list;
          const expected = sw?.expected ?? (isStaticBulk ? 1 : 0);
          const finishedFlag = isStaticBulk
            ? sw?.bulkDone === true
            : sw?.listDone === true;
          const done = finishedFlag
            ? expected
            : Math.min(sw?.prepared ?? 0, expected);
          prepareExpected += expected;
          prepareDone += done;
          sourceDone = idle && finishedFlag && expected > 0;
        }
        sourceDoneById.set(sourceId, sourceDone);
      }

      let assemblyBlocked = false;
      const datasetReadyById = new Map<string, boolean>();
      for (const datasetId of groupDatasets) {
        const dataset = plan.datasets[datasetId];
        const depsDone = dataset.sources.every(
          (sid) => sourceDoneById.get(sid) === true,
        );
        if (!dataset.assemble) {
          datasetReadyById.set(datasetId, depsDone);
          continue;
        }
        const assembly = progress.assemblies.get(datasetId);
        const blocked =
          assembly?.status === "failed" ||
          assembly?.job?.phase === "failed" ||
          (assembly?.job?.blockedUntil ?? 0) > now;
        if (blocked) {
          assemblyBlocked = true;
          reasons.prepare ??= {
            text: "Assembling dataset " + datasetId + " failed",
          };
        }
        const asmDone =
          depsDone &&
          !blocked &&
          !!assembly?.ready &&
          assembly.status === "completed" &&
          assembly.job?.phase === "done";
        datasetReadyById.set(datasetId, asmDone);
      }

      const upstreamDone = groupDatasets.every((id) =>
        datasetReadyById.get(id),
      );
      const prepareStatus: Status =
        prepareBlocked || assemblyBlocked || fleetErr
          ? "BLOCKED"
          : upstreamDone
            ? "COMPLETED"
            : "RUNNING";
      let prepareStage: DateStage | CountStage;
      if (allDateSources && dateTargets.length) {
        const target = dateTargets.reduce((a, b) => (a < b ? a : b));
        const stage: DateStage = {
          status: prepareStatus,
          progress_type: "DATE",
          target_date: midnight(target),
        };
        if (prepareStatus === "COMPLETED") {
          stage.done_date = midnight(target);
        } else if (dateDones.every((d): d is string => d !== undefined)) {
          const lagging = dateDones.reduce((a, b) => (a > b ? a : b));
          stage.done_date = midnight(lagging);
        }
        prepareStage = stage;
      } else {
        prepareStage = countStage(prepareExpected, prepareDone, prepareStatus);
      }

      let transformExpected = 0;
      let transformDoneCount = 0;
      let transformSkippedCount = 0;
      let transformRejectedCount = 0;
      let transformBlocked = false;
      let allTransformsDone = true;
      let canAdvance = false;
      let allFiniteExpected = true;
      let transformSeen = 0;
      let transformWaiting = 0;
      let transformActive = 0;
      let transformRetrying = 0;
      let transformHeld = 0;
      let transformRetryAt = 0;

      for (const transformId of groupTransforms) {
        const datasetId = plan.transforms[transformId].dataset;
        const dataset = plan.datasets[datasetId];
        const { counts, nextRetryAt } = progress.transforms.get(transformId)!;
        const total = Object.values(counts).reduce((sum, n) => sum + n, 0);

        let base = progress.assemblies.get(datasetId)?.job?.declaredCount ?? 0;
        if (!dataset.assemble) {
          const sourceId = dataset.sources[0];
          const sw = validSource(sourceId);
          const isFiniteDirect = Boolean(resolvedSources.get(sourceId)!.list);
          if (!isFiniteDirect) allFiniteExpected = false;
          base = isFiniteDirect ? (sw?.expected ?? 0) : (sw?.prepared ?? 0);
        }
        const expected = Math.max(base, total);
        const done = counts.completed ?? 0;
        const skipped = counts.skipped ?? 0;
        const rejected = counts.rejected ?? 0;
        const retrying = counts.failed ?? 0;
        transformExpected += expected;
        transformDoneCount += done;
        transformSkippedCount += skipped;
        transformRejectedCount += rejected;
        transformSeen += total;
        transformWaiting += (counts.pending ?? 0) + (counts.ready ?? 0);
        transformActive += counts.running ?? 0;
        transformRetrying += retrying;
        transformHeld += (counts.blocked ?? 0) + retrying;
        if (retrying && nextRetryAt > now)
          transformRetryAt = transformRetryAt
            ? Math.min(transformRetryAt, nextRetryAt)
            : nextRetryAt;

        if (counts.blocked) {
          transformBlocked = true;
          reasons.transform ??= {
            issue: "TRANSFORM_FAILED",
            text: "Transform " + transformId + " is paused on failed records",
          };
        }
        const held =
          !counts.pending &&
          !counts.ready &&
          !counts.running &&
          retrying > 0 &&
          nextRetryAt > now;
        // `expected` includes ready, running and blocked records.
        const doneHere =
          datasetReadyById.get(datasetId) === true &&
          retrying === 0 &&
          done + skipped + rejected >= expected;
        if (!doneHere) allTransformsDone = false;
        if (!doneHere && !held) canAdvance = true;
      }

      // Failed records retry on their own while the rest go on. Only a paused
      // branch, or a group with nothing left but retries in backoff, is stopped.
      const transformStatus: Status = allTransformsDone
        ? "COMPLETED"
        : transformBlocked || (upstreamDone && !canAdvance)
          ? "BLOCKED"
          : "RUNNING";
      if (transformStatus === "BLOCKED")
        reasons.transform ??= {
          issue: "TRANSFORM_FAILED",
          text: "Failed transform records are waiting to retry",
        };

      const stages: NonNullable<Heartbeat["stages"]> = {
        prepare: prepareStage,
        transform: countStage(
          transformExpected,
          transformDoneCount,
          transformStatus,
        ),
      };

      let pubBlocked = false;
      let pubDone = true;
      let cliVersion: string | undefined;
      if (c.publish?.enabled) {
        const pub = publisherMap.get(group);
        if (pub?.cliVersion) cliVersion = pub.cliVersion;
        detail.publish_dry_run = !!c.publish.dryRun;
        if (pub) {
          const pr = pub.pending?.pr ?? pub.last?.pr;
          detail.publish_phase = publishPhase(pub.stage, !!pub.pending);
          if (pr && pr.startsWith("https://")) {
            detail.publish_pr_url = pr;
            const number = /\/pull\/(\d+)/.exec(pr)?.[1];
            if (number) detail.publish_pr_number = Number(number);
          }
          if ((pub.nextRetryAt ?? 0) > now)
            detail.publish_next_at = iso(pub.nextRetryAt!);
          if (pub.retryAttempt !== undefined)
            detail.publish_attempt = pub.retryAttempt;
          if (pub.last?.publishedAt)
            detail.publish_last_at = iso(pub.last.publishedAt);
        }
        const pubMatchesPin = pub?.activePin === plan.configCommit;
        pubBlocked =
          (pub?.stage === "failed" || pub?.stage === "blocked") &&
          (pub.fenceBlocked === true ||
            (pub.errorPin ?? pub.activePin ?? plan.configCommit) ===
              plan.configCommit);
        const pubBusy =
          pubMatchesPin &&
          (pub.stage === "ingesting" || pub.stage === "building");
        const remainingUpstream = allFiniteExpected
          ? transformExpected -
            transformDoneCount -
            transformSkippedCount -
            transformRejectedCount
          : 0;
        // Until the publisher adopts a new version, its counts are still right.
        const mined = pub?.activePin
          ? pub.mined
          : { records: 0, published: 0, pinCursor: 0 };
        // A redone output is one more for the publisher, but no new record.
        const redone = (before?: number) =>
          db ? countRedone(db, group, plan.configCommit, before) : 0;
        const taken = mined?.pinCursor ?? 0;
        const unIngested = Math.max(
          0,
          transformDoneCount - (taken - redone(taken)),
        );
        const publishExpected =
          (mined?.records ?? 0) + unIngested + remainingUpstream;

        if (pub === undefined) {
          // Counting a large group can take longer than the read waits. A zero
          // would look like lost work, so repeat what it told last, if anything.
          for (const [stage, last] of Object.entries(
            lastPublished.get(stopKeyFor(group)) ?? {},
          ) as ["upload" | "publish", CountStage | DateStage][])
            stages[stage] = {
              ...last,
              status: c.publish.dryRun ? "STOPPED" : "RUNNING",
            };
          pubDone = false;
        } else if (pub?.rereading) {
          // Half a count would look like lost work.
          pubDone = false;
        } else if (!mined) {
          // The publisher cannot read its catalog, so there is nothing to count.
          pubBlocked = true;
          reasons.publish ??= { text: "The publisher cannot read its catalog" };
        } else if (c.publish.dryRun) {
          stages.upload = countStage(publishExpected, 0, "STOPPED");
          stages.publish = countStage(publishExpected, 0, "STOPPED");
          pubDone = !pubBlocked && !pubBusy;
        } else {
          const { records, published } = mined;
          const build = pubMatchesPin ? pub.lastBuild : undefined;
          const up = pub?.lastUpload;
          const uploadIsLatest =
            !!up &&
            !!build &&
            build.configCommit === plan.configCommit &&
            build.pinCursor === mined.pinCursor &&
            up.cid === build.cid &&
            up.snapshotHash === build.snapshotHash;
          // An older upload can hold every record but not its latest output.
          const older = up?.minedRecords ?? 0;
          const uploaded = uploadIsLatest
            ? records
            : Math.max(published, older < publishExpected ? older : 0);
          const settled =
            pub?.stage === "published" ||
            pub?.stage === "unchanged" ||
            pub?.stage === "empty";
          const readyForCommit =
            pubMatchesPin &&
            !pubBusy &&
            pub.stage !== "idle" &&
            pub.stage !== "dry-run" &&
            pub.pinCursor >= transformDoneCount + redone();
          const nothingToPublish =
            settled &&
            transformRejectedCount === 0 &&
            upstreamDone &&
            allTransformsDone;
          const complete = (done: number) =>
            readyForCommit &&
            (publishExpected ? done >= publishExpected : nothingToPublish);

          const publishStatus: Status = pubBlocked
            ? "BLOCKED"
            : settled && complete(published)
              ? "COMPLETED"
              : "RUNNING";

          const uploadStatus: Status = complete(uploaded)
            ? "COMPLETED"
            : pubBlocked
              ? "BLOCKED"
              : "RUNNING";

          stages.upload = countStage(publishExpected, uploaded, uploadStatus);
          stages.publish = countStage(
            publishExpected,
            published,
            publishStatus,
          );
          pubDone = publishStatus === "COMPLETED";
        }
        if (pub !== undefined && stages.upload && stages.publish)
          lastPublished.set(stopKeyFor(group), {
            upload: stages.upload,
            publish: stages.publish,
          });
      }

      const overallStatus: Status =
        prepareStatus === "BLOCKED" ||
        transformStatus === "BLOCKED" ||
        pubBlocked
          ? "BLOCKED"
          : hasRecurring
            ? "RUNNING"
            : prepareStatus === "COMPLETED" &&
                transformStatus === "COMPLETED" &&
                pubDone
              ? "COMPLETED"
              : "RUNNING";

      const source = sourceUrl(
        plan.sources[groupSources[0]].host,
        canonical.fips,
      );
      lastSource.set(stopKeyFor(group), source);
      if (pubBlocked) {
        const pub = publisherMap.get(group);
        const reason = reasons.publish ?? {
          text: pub?.error ?? "publish " + (pub?.stage ?? "blocked"),
        };
        reasons.upload ??= reason;
        reasons.publish ??= reason;
      }
      const made = makeBeat(group, overallStatus, source, stages);
      // Running totals, the pace and the publication, beside the stages.
      Object.assign(detail, {
        skipped_count: transformSkippedCount,
        rejected_count: transformRejectedCount,
        waiting_count: transformWaiting,
        retrying_count: transformRetrying,
        active_count: transformActive,
        failed_dates_count: failedDates,
      });
      if (allFiniteExpected)
        detail.upstream_count = Math.max(0, transformExpected - transformSeen);
      if (pausedUntil - now > 15000) detail.paused_until = iso(pausedUntil);
      const rateKey = stopKeyFor(group);
      const before = lastDone.get(rateKey);
      if (before && now > before.at && now - before.at <= 15 * 60000) {
        const perMinute = Math.max(
          0,
          ((transformDoneCount - before.done) * 60000) / (now - before.at),
        );
        detail.per_minute = Math.round(perMinute * 100) / 100;
        const left =
          transformExpected -
          transformDoneCount -
          transformSkippedCount -
          transformRejectedCount;
        if (allFiniteExpected && perMinute > 0 && left > 0)
          detail.eta_at = iso(now + (left / perMinute) * 60000);
      }
      lastDone.set(rateKey, { done: transformDoneCount, at: now });
      Object.assign(made.body, detail);
      if (transformHeld) heldOf.set(made.body, { transform: transformHeld });
      const publishRetry = publisherMap.get(group)?.nextRetryAt ?? 0;
      retryOf.set(made.body, {
        ...(transformRetryAt && { transform: transformRetryAt }),
        ...(pubBlocked &&
          publishRetry > now && {
            upload: publishRetry,
            publish: publishRetry,
          }),
      });
      reasonsOf.set(made.body, reasons);
      if (cliVersion) cliOf.set(made.body, cliVersion);
      out.push(made);
    }
    // Nothing is final until the old progress has been moved and checked.
    if (!db)
      for (const { body } of out)
        for (const part of [body, ...Object.values(body.stages!)])
          if (part.status === "COMPLETED") part.status = "RUNNING";
    return out;
  }

  let streamSettings: ReturnType<typeof effectiveTimes> | undefined;
  return async function beat() {
    const cfg = await load();
    const hb = cfg.heartbeat;
    if (!hb) return [];
    const ip = hb.ipAddress ?? (await detect());
    if (!ip) return [];
    const fleet = await read<FleetStatus>(
      "/HarvestFleet/" + cfg.nodeId + "/status",
    );
    const results: BeatResult[] = [];
    await logs.prune().catch(() => {});

    // Versions on every beat; for a BLOCKED beat, why, and for an issue one
    // line cannot explain, the log on this node's IPFS node.
    const finish = async (name: string, body: Heartbeat) => {
      body.node_version = runningVersion;
      body.node_id = cfg.nodeId;
      const cli = cliOf.get(body);
      if (cli) body.cli_version = cli;
      const streamKey = name + "\0" + body.data_group;
      // The stream's settings are a mining_source_settings vertex in Persist, dated by when they took effect here.
      const settings = STREAM_SETTINGS.map((f) => [f, body[f] ?? null]);
      if (settings.some(([, v]) => v !== null)) {
        streamSettings ??= effectiveTimes(
          join(cfg.storage.root, "stream-settings-effective.json"),
        );
        await streamSettings.load();
        const key = createHash("sha256")
          .update(JSON.stringify(settings))
          .digest("hex");
        body.settings_effective_at = isoSecond(
          streamSettings.at(`stream:${streamKey}`, key, Date.now()),
        );
        await streamSettings.save();
      }
      if (body.status !== "BLOCKED") {
        issueSince.delete(streamKey);
        return;
      }
      const picked = pickIssue(body.stages, reasonsFor(body), ip);
      body.issue = picked.issue;
      if (picked.detail) body.issue_detail = picked.detail;
      // BLOCKED means the stage stopped; a slowed stage keeps RUNNING.
      body.issue_severity = "STOP";
      const now = Date.now();
      const first = issueSince.get(streamKey);
      const since = first?.issue === picked.issue ? first.at : now;
      issueSince.set(streamKey, { issue: picked.issue, at: since });
      body.issue_since = iso(since);
      const stage = picked.stage as keyof Reasons;
      const retryAt = retryOf.get(body)?.[stage];
      if (retryAt && retryAt > now) body.issue_retry_at = iso(retryAt);
      const held = heldOf.get(body)?.[stage];
      if (held) body.issue_count = held;
      if (!needsLog(picked.issue)) return;
      const key = [
        name,
        body.data_group,
        picked.issue,
        picked.detail ?? "",
      ].join("\0");
      const header = [
        "county: " + name + " (" + body.county + ")",
        "data group: " + body.data_group,
        "source: " + body.source,
        "stage: " + picked.stage,
        "issue: " + picked.issue,
        "node: " + runningVersion + (cli ? ", elephant-cli " + cli : ""),
        "at: " + new Date().toISOString(),
        "",
        picked.text ?? "(no error message)",
      ].join("\n");
      const uri = await logs.uri(key, header, ip);
      if (uri) body.issue_log_uri = uri;
    };
    // 2 is heartbeat v2, 1 the model#156 format, 0 the format before it.
    const format = (body: Heartbeat, level: number) => {
      const copy = { ...body };
      if (level < 2) for (const f of V2_FIELDS) delete copy[f];
      if (level < 1) for (const f of NEW_FIELDS) delete copy[f];
      return copy;
    };

    const postBeat = async (
      name: string,
      enabled: boolean,
      stopKey: string,
      body: Heartbeat,
      dataGroup?: string,
    ) => {
      const label = dataGroup ? `${name} (${dataGroup})` : name;
      const post = (input: Heartbeat) =>
        send(HEARTBEAT_URL, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ input }),
          signal: AbortSignal.timeout(30000),
        });
      try {
        await finish(name, body).catch((e) =>
          console.warn("Cannot add the issue to the heartbeat:", String(e)),
        );
        const now = Date.now();
        let level = now < oldFormatUntil ? 0 : now < v1FormatUntil ? 1 : 2;
        let res = await post(format(body, level));
        if (
          res.status === 400 &&
          level === 2 &&
          V2_FIELDS.some((f) => body[f] !== undefined)
        ) {
          v1FormatUntil = Date.now() + 3600000;
          level = 1;
          res = await post(format(body, level));
        }
        if (
          res.status === 400 &&
          level === 1 &&
          NEW_FIELDS.some((f) => body[f] !== undefined)
        ) {
          oldFormatUntil = Date.now() + 3600000;
          res = await post(format(body, 0));
        }
        results.push({
          county: name,
          ...(dataGroup && { dataGroup }),
          status: body.status,
          http: res.status,
        });
        if (!res.ok) console.warn("Heartbeat refused for", label, res.status);
        else if (!enabled) stopped.add(stopKey);
        else stopped.delete(stopKey);
      } catch (e) {
        console.warn("Heartbeat failed for", label, String(e));
      }
    };

    for (const [name, configured] of Object.entries(cfg.counties)) {
      if (isSharedInputCounty(configured)) {
        if (configured.owner !== cfg.nodeId) continue;
        const beats = await sharedBeats(
          ip,
          cfg.nodeId,
          name,
          configured,
          fleet,
        );
        for (const { group, body } of beats)
          await postBeat(
            name,
            configured.enabled,
            `${name}\0${body.data_group}`,
            body,
            group,
          );
        continue;
      }
      const c = { ...configured, fips: countyFips(name, configured) };
      if (c.owner !== cfg.nodeId || !c.fips) continue;
      if (!c.enabled && stopped.has(name)) continue;
      const body =
        c.prepare && c.enabled
          ? await workerBeat(ip, name, c, fleet?.counties?.[name])
          : await archiveBeat(ip, name, c, fleet?.counties?.[name]);
      if (!body) continue;
      await postBeat(name, c.enabled, name, body);
    }
    return results;
  };
}
