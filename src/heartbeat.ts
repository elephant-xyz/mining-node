import { day } from "./schedule.ts";
import { uploadedRecords } from "./cli-publish.ts";
import { paths } from "./publish-run.ts";
import { canonicalCounty, countyFips, resolveStateCounty } from "./fips.ts";
import { mergeLog } from "./merge-log.ts";
import {
  isSharedInputCounty,
  resolveSourceConfig,
  type Config,
  type SharedInputCountyConfig,
} from "./config.ts";
import {
  FULL_COMMIT_SHA,
  planFingerprint,
  sourceWorkerKey,
  type CountyPlan,
  type PinnedCountyPlan,
} from "./county-plan.ts";
import { datasetTrackerKey, type DatasetTrackerStatus } from "./input-state.ts";
import {
  transformWorkerKey,
  type AssemblyJobState,
  type TransformWorkerStatus,
} from "./dataset-dispatch.ts";
import type { SourceWorkerStatus } from "./source-worker.ts";
import {
  sharedPublisherKey,
  type SharedPublisherStatus,
} from "./shared-publisher.ts";
import type { PublisherStatus } from "./mortgage-publisher.ts";
import type { Stage, WorkerStatus } from "./mining-worker.ts";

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

function countStage(expected: number, done = 0, status?: Status): CountStage {
  return {
    status: status ?? (done >= expected ? "COMPLETED" : "RUNNING"),
    progress_type: "COUNT",
    expected_count: expected,
    done_count: Math.min(done, expected),
  };
}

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
} | null;

type FleetStatus = {
  counties?: Record<string, string>;
  error?: string;
} | null;

export type BeatResult = {
  county: string;
  dataGroup?: string;
  status: Status;
  http: number;
};

function isFleetError(fleet: FleetStatus, name: string): boolean {
  if (fleet?.error) return true;
  const s = fleet?.counties?.[name];
  return (
    s !== undefined &&
    (s.startsWith("plan error:") ||
      s.startsWith("config error:") ||
      s === "owner mismatch" ||
      s === "assignment error")
  );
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

function cachedRead<T>(
  cache: Map<string, Promise<T | null>>,
  key: string,
  loader: () => Promise<T | null>,
): Promise<T | null> {
  let pending = cache.get(key);
  if (!pending) {
    pending = loader();
    cache.set(key, pending);
  }
  return pending;
}

export function heartbeats(
  ingress: string,
  load: () => Promise<Config>,
  key = process.env.HEARTBEAT_API_KEY,
  send: typeof fetch = fetch,
  detect = publicIp(send),
  merges = mergeLog("data/merge"),
  uploads = uploadedRecords,
) {
  // A county (or shared publication group) disabled since the last beat gets
  // one STOPPED, then silence.
  const stopped = new Set<string>();
  async function read<T>(path: string, body?: unknown): Promise<T | null> {
    try {
      const res = await send(ingress + path, {
        method: "POST",
        ...(body !== undefined
          ? {
              headers: { "content-type": "application/json" },
              body: JSON.stringify(body),
            }
          : {}),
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
    const blocked = (w: WorkerStatus | null) =>
      !!w?.error || (w?.blockedUntil ?? 0) > now;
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
    siteCache: Map<string, Promise<SiteStatus>>,
    providerCache: Map<string, Promise<number | null>>,
  ): Promise<{ group: string; stopKey: string; body: Heartbeat }[]> {
    let canonical: ReturnType<typeof canonicalCounty>;
    try {
      canonical = canonicalCounty(name, c);
    } catch {
      return [];
    }
    const stopKeyFor = (group: string) => `${name}\0${group.toLowerCase()}`;
    const fallbackSource = "https://" + c.hosts[0] + "/";
    if (!c.enabled) {
      return c.dataGroups
        .filter((group) => !stopped.has(stopKeyFor(group)))
        .map((group) => ({
          group,
          stopKey: stopKeyFor(group),
          body: {
            ip_address: ip,
            data_group: group.toLowerCase(),
            source: fallbackSource,
            county: canonical.fips,
            status: "STOPPED",
          },
        }));
    }

    const fleetErr = isFleetError(fleet, name);
    const expectedFingerprint = planFingerprint(name, c);
    const pinned = await read<PinnedCountyPlan>(
      "/HarvestFleet/" + nodeId + "/pinnedPlan",
      name,
    );
    const plan: CountyPlan | null =
      pinned?.plan &&
      pinned.fingerprint === expectedFingerprint &&
      pinned.plan.fips === canonical.fips &&
      pinned.plan.state === c.state &&
      resolveStateCounty(pinned.plan.state, pinned.plan.county)?.county ===
        canonical.county &&
      FULL_COMMIT_SHA.test(pinned.plan.configCommit)
        ? pinned.plan
        : null;

    if (!plan) {
      return c.dataGroups.map((group) => ({
        group,
        stopKey: stopKeyFor(group),
        body: {
          ip_address: ip,
          data_group: group.toLowerCase(),
          source: fallbackSource,
          county: canonical.fips,
          status: fleetErr ? "BLOCKED" : "RUNNING",
        },
      }));
    }

    const now = Date.now();
    const sourceIds = Object.keys(plan.sources);
    const datasetIds = Object.keys(plan.datasets);
    const assembledDatasetIds = datasetIds.filter((id) =>
      Boolean(plan.datasets[id].assemble),
    );
    const transformIds = Object.keys(plan.transforms);
    const [
      sourceMap,
      siteMap,
      providerMap,
      trackerMap,
      assemblerMap,
      transformMap,
      publisherMap,
    ] = await Promise.all([
      fetchMap(sourceIds, (sourceId) =>
        read<SourceWorkerStatus>(
          "/SourceWorker/" + sourceWorkerKey(name, sourceId) + "/status",
        ),
      ),
      fetchMap(sourceIds, (sourceId) => {
        const site = resolveSourceConfig(c, sourceId).site;
        return cachedRead(siteCache, site, () =>
          read<SiteStatus>("/SitePacer/" + site + "/status"),
        );
      }),
      fetchMap(sourceIds, (sourceId) => {
        const groupName = resolveSourceConfig(c, sourceId).pacing.group?.name;
        return groupName
          ? cachedRead(providerCache, groupName, () =>
              read<number>("/ProviderPacer/" + groupName + "/status"),
            )
          : Promise.resolve(null);
      }),
      fetchMap(datasetIds, (datasetId) =>
        read<DatasetTrackerStatus>(
          "/DatasetTracker/" +
            datasetTrackerKey(plan.fips, datasetId, plan.configCommit) +
            "/status",
        ),
      ),
      fetchMap(assembledDatasetIds, (datasetId) =>
        read<AssemblyJobState>(
          "/DatasetAssembler/" +
            datasetTrackerKey(plan.fips, datasetId, plan.configCommit) +
            "/status",
        ),
      ),
      fetchMap(transformIds, (transformId) =>
        read<TransformWorkerStatus>(
          "/TransformWorker/" +
            transformWorkerKey(
              plan.fips,
              plan.transforms[transformId].dataset,
              transformId,
              plan.configCommit,
            ) +
            "/status",
        ),
      ),
      c.publish?.enabled
        ? fetchMap(c.dataGroups, (group) =>
            read<SharedPublisherStatus>(
              "/SharedPublisher/" +
                sharedPublisherKey(plan.fips, group) +
                "/status",
            ),
          )
        : Promise.resolve(new Map<string, SharedPublisherStatus | null>()),
    ]);

    const validTracker = (datasetId: string): DatasetTrackerStatus | null => {
      const raw = trackerMap.get(datasetId) ?? null;
      return raw &&
        raw.meta.configCommit === plan.configCommit &&
        raw.meta.county.fips === plan.fips &&
        raw.meta.datasetId === datasetId
        ? raw
        : null;
    };

    const out: { group: string; stopKey: string; body: Heartbeat }[] = [];
    for (const group of c.dataGroups) {
      const groupTransforms = plan.publications[group];
      if (!groupTransforms?.length) {
        out.push({
          group,
          stopKey: stopKeyFor(group),
          body: {
            ip_address: ip,
            data_group: group.toLowerCase(),
            source: fallbackSource,
            county: plan.fips,
            status: fleetErr ? "BLOCKED" : "RUNNING",
          },
        });
        continue;
      }

      const groupDatasets = [
        ...new Set(groupTransforms.map((tid) => plan.transforms[tid].dataset)),
      ];
      const groupSources = [
        ...new Set(groupDatasets.flatMap((did) => plan.datasets[did].sources)),
      ];

      let prepareExpected = 0;
      let prepareDone = 0;
      let prepareBlocked = false;
      let allSourcesDone = true;
      let allDateSources = true;
      let hasRecurring = false;
      const dateTargets: string[] = [];
      const dateDones: (string | undefined)[] = [];
      const sourceDoneById = new Map<string, boolean>();

      for (const sourceId of groupSources) {
        const resolved = resolveSourceConfig(c, sourceId);
        const planned = plan.sources[sourceId];
        const rawSw = sourceMap.get(sourceId) ?? null;
        const sw =
          rawSw &&
          rawSw.configCommit === plan.configCommit &&
          (!rawSw.mode || rawSw.mode === planned.mode)
            ? rawSw
            : null;
        const site = siteMap.get(sourceId) ?? null;
        const providerNext = providerMap.get(sourceId) ?? 0;
        const challenged =
          site?.challengedAt !== undefined &&
          site.challengedAt >= resolved.pacing.clearChallenge;
        const cooldown =
          Math.max(site?.next ?? 0, providerNext ?? 0) - now > 15000;
        const swBlocked =
          challenged ||
          cooldown ||
          !!sw?.error ||
          (sw?.blockedUntil ?? 0) > now;
        if (swBlocked) prepareBlocked = true;

        const isDateSource = planned.mode === "list" && !resolved.list;
        if (!isDateSource) allDateSources = false;
        if (resolved.recent) hasRecurring = true;

        let sourceDone = false;
        if (isDateSource) {
          const prepared = sw?.prepared ?? 0;
          prepareExpected += prepared;
          prepareDone += prepared;

          const passMatch =
            !resolved.backfill ||
            sw?.pass === undefined ||
            sw.pass === resolved.backfill.pass;
          const backfillDone =
            !resolved.backfill ||
            (!!sw &&
              passMatch &&
              !!sw.cursor &&
              sw.cursor < resolved.backfill.through);
          const recentDone =
            !resolved.recent ||
            (resolved.backfill ? !sw?.recent : !sw?.recent && !!sw?.lastRecent);
          sourceDone =
            !!sw &&
            !swBlocked &&
            !sw.running &&
            !sw.retries?.length &&
            backfillDone &&
            recentDone;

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
          sourceDone =
            !!sw &&
            !swBlocked &&
            !sw.running &&
            !sw.retries?.length &&
            finishedFlag &&
            expected > 0 &&
            done >= expected;
        }
        sourceDoneById.set(sourceId, sourceDone);
        if (!sourceDone) allSourcesDone = false;
      }

      let assemblyBlocked = false;
      let allAssembliesDone = true;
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
        const tracker = validTracker(datasetId);
        const asmJob = assemblerMap.get(datasetId) ?? null;
        const blocked =
          tracker?.assembly?.status === "failed" ||
          asmJob?.phase === "failed" ||
          !!asmJob?.lastError ||
          (asmJob?.blockedUntil ?? 0) > now;
        if (blocked) assemblyBlocked = true;
        const asmDone =
          depsDone &&
          !blocked &&
          tracker !== null &&
          tracker.assemblyReady &&
          tracker.assembly?.status === "completed" &&
          asmJob?.phase === "done";
        if (!asmDone) allAssembliesDone = false;
        datasetReadyById.set(datasetId, asmDone);
      }

      const upstreamDone = allSourcesDone && allAssembliesDone;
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
      let transformBlocked = false;
      let allTransformsDone = true;
      let allFiniteExpected = true;

      for (const transformId of groupTransforms) {
        const datasetId = plan.transforms[transformId].dataset;
        const dataset = plan.datasets[datasetId];
        const tracker = validTracker(datasetId);
        const asmJob = dataset.assemble
          ? (assemblerMap.get(datasetId) ?? null)
          : null;
        const tc = tracker?.counts.transforms[transformId];
        const tw = transformMap.get(transformId) ?? null;
        const tcTotal = tc
          ? tc.ready + tc.running + tc.failed + tc.completed
          : 0;

        let expected: number;
        if (dataset.assemble) {
          expected = Math.max(
            asmJob?.declaredCount ?? 0,
            tracker?.counts.readyRecords ?? 0,
            tcTotal,
          );
        } else {
          const sourceId = dataset.sources[0];
          const resolved = resolveSourceConfig(c, sourceId);
          const rawSw = sourceMap.get(sourceId) ?? null;
          const sw =
            rawSw && rawSw.configCommit === plan.configCommit ? rawSw : null;
          const isFiniteDirect = Boolean(resolved.list);
          if (!isFiniteDirect) allFiniteExpected = false;
          const sourceBase = isFiniteDirect
            ? (sw?.expected ?? 0)
            : (sw?.prepared ?? 0);
          expected = Math.max(
            sourceBase,
            tracker?.counts.readyRecords ?? 0,
            tcTotal,
          );
        }
        const done = tc?.completed ?? 0;
        transformExpected += expected;
        transformDoneCount += done;

        const blocked =
          (tc?.failed ?? 0) > 0 ||
          (tw?.pendingRetries ?? 0) > 0 ||
          !!tw?.lastError ||
          (tw?.nextRetryAt ?? 0) > now;
        if (blocked) transformBlocked = true;

        const datasetReady = datasetReadyById.get(datasetId) === true;
        const doneHere =
          datasetReady &&
          !blocked &&
          (tc?.ready ?? 0) === 0 &&
          (tc?.running ?? 0) === 0 &&
          done >= expected &&
          (expected > 0 ? tracker !== null && tc !== undefined : true);
        if (!doneHere) allTransformsDone = false;
      }

      const transformStatus: Status = transformBlocked
        ? "BLOCKED"
        : allTransformsDone
          ? "COMPLETED"
          : "RUNNING";
      const transformStage = countStage(
        transformExpected,
        transformDoneCount,
        transformStatus,
      );

      const stages: NonNullable<Heartbeat["stages"]> = {
        prepare: prepareStage,
        transform: transformStage,
      };

      let pubBlocked = false;
      let pubDone = true;
      if (c.publish?.enabled) {
        const dry = Boolean(c.publish.dryRun);
        const pub = publisherMap.get(group) ?? null;
        const pubMatchesPin =
          pub !== null && pub.activePin === plan.configCommit;
        pubBlocked = pub?.stage === "failed" || pub?.stage === "blocked";
        const pubBusy = pub?.stage === "ingesting" || pub?.stage === "building";
        const baseExpected = allFiniteExpected
          ? transformExpected
          : transformDoneCount;
        const remainingUpstream = Math.max(
          0,
          baseExpected - transformDoneCount,
        );
        const unIngested = pubMatchesPin
          ? Math.max(0, transformDoneCount - pub.pinCursor)
          : 0;
        const publishExpected = pubMatchesPin
          ? Math.max(
              baseExpected,
              pub.counts.activeSlots + unIngested + remainingUpstream,
            )
          : baseExpected;

        if (dry) {
          stages.upload = countStage(publishExpected, 0, "STOPPED");
          stages.publish = countStage(publishExpected, 0, "STOPPED");
          pubDone = !pubBlocked && !pubBusy;
        } else {
          const covers = (meta?: { configCommit?: string; cid: string }) =>
            pubMatchesPin &&
            !!meta &&
            (meta.configCommit === plan.configCommit ||
              (pub.stage === "unchanged" &&
                (!pub.lastBuild || meta.cid === pub.lastBuild.cid)));
          const coveredSlots = !pubMatchesPin
            ? 0
            : covers(pub.pending)
              ? pub.pending!.slotCount
              : covers(pub.last)
                ? pub.last!.slotCount
                : 0;
          const uploadedSlots = !pubMatchesPin
            ? 0
            : Math.max(pub.counts.uploadedSlots, coveredSlots);
          const readyForCommit =
            pubMatchesPin &&
            !pubBusy &&
            pub.stage !== "idle" &&
            pub.stage !== "dry-run" &&
            pub.pinCursor >= transformDoneCount;
          const emptyComplete =
            publishExpected === 0 &&
            upstreamDone &&
            allTransformsDone &&
            pub?.stage === "empty";

          const publishStatus: Status = pubBlocked
            ? "BLOCKED"
            : !readyForCommit
              ? "RUNNING"
              : emptyComplete ||
                  (publishExpected > 0 &&
                    coveredSlots >= publishExpected &&
                    (pub.stage === "published" || pub.stage === "unchanged"))
                ? "COMPLETED"
                : "RUNNING";

          const uploadStatus: Status =
            readyForCommit &&
            publishExpected > 0 &&
            uploadedSlots >= publishExpected
              ? "COMPLETED"
              : pubBlocked
                ? "BLOCKED"
                : readyForCommit && emptyComplete
                  ? "COMPLETED"
                  : "RUNNING";

          stages.upload = countStage(
            publishExpected,
            uploadedSlots,
            uploadStatus,
          );
          stages.publish = countStage(
            publishExpected,
            coveredSlots,
            publishStatus,
          );
          pubDone =
            uploadStatus === "COMPLETED" && publishStatus === "COMPLETED";
        }
      }

      const overallStatus: Status =
        fleetErr ||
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

      const sourceHost = plan.sources[groupSources[0]]?.host ?? c.hosts[0];
      out.push({
        group,
        stopKey: stopKeyFor(group),
        body: {
          ip_address: ip,
          data_group: group.toLowerCase(),
          source: "https://" + sourceHost + "/",
          county: plan.fips,
          status: overallStatus,
          stages,
        },
      });
    }
    return out;
  }

  return async function beat() {
    const cfg = await load();
    const hb = cfg.heartbeat;
    if (!hb || !key) return [];
    const ip = hb.ipAddress ?? (await detect());
    if (!ip) return [];
    const fleet = await read<FleetStatus>(
      "/HarvestFleet/" + cfg.nodeId + "/status",
    );
    const siteCache = new Map<string, Promise<SiteStatus>>();
    const providerCache = new Map<string, Promise<number | null>>();
    const results: BeatResult[] = [];

    const postBeat = async (
      name: string,
      enabled: boolean,
      stopKey: string,
      body: Heartbeat,
      dataGroup?: string,
    ) => {
      const label = dataGroup ? `${name} (${dataGroup})` : name;
      try {
        const res = await send(hb.url, {
          method: "POST",
          headers: { "content-type": "application/json", "x-api-key": key },
          body: JSON.stringify({ input: body }),
          signal: AbortSignal.timeout(30000),
        });
        results.push(
          dataGroup
            ? { county: name, dataGroup, status: body.status, http: res.status }
            : { county: name, status: body.status, http: res.status },
        );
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
          siteCache,
          providerCache,
        );
        for (const item of beats)
          await postBeat(
            name,
            configured.enabled,
            item.stopKey,
            item.body,
            item.group,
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
