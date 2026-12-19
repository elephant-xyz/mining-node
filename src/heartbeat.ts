import { day } from "./schedule.ts";
import { recordDays, uploadedRecords } from "./cli-publish.ts";
import { paths } from "./publish-run.ts";
import { countyFips } from "./fips.ts";
import { mergeLog } from "./merge-log.ts";
import { groupKey } from "./mortgage-publish.ts";
import type { Config } from "./config.ts";
import type { PublisherStatus } from "./mortgage-publisher.ts";
import {
  recordFailures,
  type Stage,
  type WorkerStatus,
} from "./mining-worker.ts";

// Heartbeats run on their own timer, outside Restate, so the API key never
// enters a journal and a failed heartbeat never affects mining.
// Cooldowns shorter than this are routine rate-limit pauses, not blocks.
const LONG = 15 * 60000;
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
};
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
  if (!c.fips) return null;
  const queued = counts
    ? counts.recent + counts.history + counts.recovery + counts.delayed
    : 0;
  const backfillDone =
    !c.backfill || (!!progress?.cursor && progress.cursor < c.backfill.through);
  let status: Status;
  if (!c.enabled) status = "STOPPED";
  // A short site cooldown is normal pacing: only a long one blocks.
  else if (
    fleetState === "challenge" ||
    (progress?.blockedUntil ?? 0) > now + LONG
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
    source: "https://" + c.hosts[0] + "/",
    county: c.fips,
    status,
  };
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

export function heartbeats(
  ingress: string,
  load: () => Promise<Config>,
  key = process.env.HEARTBEAT_API_KEY,
  send: typeof fetch = fetch,
  detect = publicIp(send),
  merges = mergeLog("data/merge"),
  uploads = uploadedRecords,
  coverage = recordDays,
) {
  // A county disabled since the last beat gets one STOPPED, then silence.
  const stopped = new Set<string>();
  async function read<T>(path: string): Promise<T | null> {
    try {
      const res = await send(ingress + path, {
        method: "POST",
        signal: AbortSignal.timeout(10000),
      });
      return res.ok ? ((await res.json()) as T) : null;
    } catch {
      return null;
    }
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
      (w?.blockedUntil ?? 0) > now + LONG;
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
    if ([prepare, transform, publish].some(blocked)) beat.status = "BLOCKED";
    else if (
      beat.status === "COMPLETED" &&
      Object.values(stages).some((s) => s.status === "RUNNING")
    )
      beat.status = "RUNNING";
    return beat;
  }
  return async function beat() {
    const cfg = await load();
    const hb = cfg.heartbeat;
    if (!hb || !key) return [];
    const ip = hb.ipAddress ?? (await detect());
    if (!ip) return [];
    const fleet = await read<{ counties?: Record<string, string> }>(
      "/HarvestFleet/" + cfg.nodeId + "/status",
    );
    const results: { county: string; status: Status; http: number }[] = [];
    for (const [name, configured] of Object.entries(cfg.counties)) {
      const c = { ...configured, fips: countyFips(name, configured) };
      if (c.owner !== cfg.nodeId || !c.fips) continue;
      if (!c.enabled && stopped.has(name)) continue;
      const body =
        c.prepare && c.enabled
          ? await workerBeat(ip, name, c, fleet?.counties?.[name])
          : await archiveBeat(ip, name, c, fleet?.counties?.[name]);
      if (!body) continue;
      try {
        const res = await send(hb.url, {
          method: "POST",
          headers: { "content-type": "application/json", "x-api-key": key },
          body: JSON.stringify({ input: body }),
          signal: AbortSignal.timeout(30000),
        });
        results.push({ county: name, status: body.status, http: res.status });
        if (!res.ok) console.warn("Heartbeat refused for", name, res.status);
        else if (!c.enabled) stopped.add(name);
        else stopped.delete(name);
      } catch (e) {
        console.warn("Heartbeat failed for", name, String(e));
      }
    }
    return results;
  };
}
