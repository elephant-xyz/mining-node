import { countyFips } from "./fips.ts";
import { mergeLog } from "./merge-log.ts";
import type { Config } from "./config.ts";
import type { PublisherStatus } from "./mortgage-publisher.ts";

// Heartbeats run on their own timer, outside Restate, so the API key never
// enters a journal and a failed heartbeat never affects mining.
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
  data_group: string; // the county input's dataGroup, lowercased
  source: string;
  county: string;
  status: Status;
  stages?: {
    prepare?: DateStage | CountStage;
    transform?: CountStage;
    upload?: CountStage;
    publish?: CountStage;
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

const midnight = (date: string) => date + "T00:00:00Z";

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
  else if (
    fleetState === "challenge" ||
    fleetState === "cooldown" ||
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
    data_group: c.dataGroup.toLowerCase(),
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
    const stage = (
      expected: number,
      done: number,
      off = false,
    ): CountStage => ({
      status: stuck
        ? "BLOCKED"
        : off
          ? "STOPPED"
          : done >= expected && !running
            ? "COMPLETED"
            : "RUNNING",
      progress_type: "COUNT",
      expected_count: expected,
      done_count: Math.min(done, expected),
    });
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
) {
  // A county disabled since the last beat gets one STOPPED, then silence.
  const stopped = new Set<string>();
  async function read<T>(path: string): Promise<T | null> {
    const res = await send(ingress + path, {
      method: "POST",
      signal: AbortSignal.timeout(10000),
    });
    return res.ok ? ((await res.json()) as T) : null;
  }
  return async function beat() {
    const cfg = await load();
    const hb = cfg.heartbeat;
    if (!hb || !key) return [];
    const ip = hb.ipAddress ?? (await detect());
    if (!ip) return [];
    const fleet = await read<{ counties?: Record<string, string> }>(
      "/HarvestFleet/" + cfg.nodeId + "/status",
    ).catch(() => null);
    const results: { county: string; status: Status; http: number }[] = [];
    for (const [name, configured] of Object.entries(cfg.counties)) {
      const c = { ...configured, fips: countyFips(name, configured) };
      if (c.owner !== cfg.nodeId || !c.fips) continue;
      if (!c.enabled && stopped.has(name)) continue;
      const [progress, counts] = c.enabled
        ? await Promise.all([
            read<Progress>("/HarvestCounty/" + name + "/status").catch(
              () => null,
            ),
            read<Counts>("/DocumentLedger/" + name + "/status").catch(
              () => null,
            ),
          ])
        : [null, null];
      const merge = await merges.progress(name).catch(() => null);
      const publish =
        c.enabled && c.publish?.enabled
          ? await read<PublisherStatus>(
              "/MortgagePublisher/" + name + "/status",
            ).catch(() => null)
          : null;
      const body = heartbeatFor(
        ip,
        c,
        fleet?.counties?.[name],
        progress,
        counts,
        Date.now(),
        merge,
        publish,
      );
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
