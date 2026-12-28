// Unattended migration of legacy single-group counties (CLI `prepare.source`
// and archive/mortgage `HarvestCounty` / `MortgagePublisher`) to shared-input
// `dataGroups` mode once a compatible Manifest v1 lands in cli-configurations.
//
// Preserves all downloaded data without re-fetching:
// 1. Waits for legacy archive queues/gaps to settle, pauses new legacy fetches,
//    and drains untransformed raw downloads into validated outputs via the
//    existing workers (MiningWorker / MortgagePublisher).
// 2. Seeds data/counties/<fips>.sqlite in chunks with completed CSV rows or
//    date cursors, guards against clobbering any pre-existing county DB, and
//    writes SharedPublisher adoption hints.
// 3. Keeps legacy data directories and YAML backups intact on disk during
//    migration; after SharedPublisher adopts and verifies them, garbage
//    collection reclaims the legacy directories after `adoptedLegacyHours`
//    (or retains them indefinitely when `adoptedLegacyHours: null`).
//
// A county that already runs in `dataGroups` mode takes its remaining legacy
// groups in the same way. Its own settings, rows and progress stay as they are:
// only the sources of the new groups are added, and the fleet then switches to
// the longer list of groups like after any other change of settings.
import { createHash } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdir, readFile } from "node:fs/promises";
import { join } from "node:path";
import { setImmediate as breathe } from "node:timers/promises";
import { isDeepStrictEqual } from "node:util";
import { and, eq, inArray, or } from "drizzle-orm";
import { fetchedRows, recordStem } from "./cli-prepare.ts";
import { listDir, pendingTransforms } from "./cli-publish.ts";
import {
  checkConfig,
  isSharedInputCounty,
  resolveSourceConfig,
  type Config,
  type LegacyCounty,
  type LegacyCountyConfig,
  type RawConfig,
  type RawCounty,
  type SharedInputCountyConfig,
} from "./config.ts";
import { openCountyDb } from "./county-db.ts";
import {
  isTransientPlanError,
  pinnedCli,
  planCounty,
  validatePlannedCounty,
  type CountyPlan,
} from "./county-plan.ts";
import {
  county as countyTable,
  records,
  sources,
  steps,
} from "./county-schema.ts";
import { resolveCounty } from "./fips.ts";
import {
  datasetsForSource,
  sourceArchiveKey,
  sourceArtifactKey,
  sourceConsumersFromPlan,
  sourceRecordKey,
  type CanonicalCounty,
} from "./input-state.ts";
import {
  collectDocuments,
  groupKey,
  readJson,
  writeJson,
  type Cli,
  type Options as MortgageOptions,
  type Progress as MortgageProgress,
} from "./mortgage-publish.ts";
import { paths } from "./publish-run.ts";
import { day, type Window } from "./schedule.ts";
import {
  legacyAdoptionHintPath,
  type LegacyAdoptionHint,
} from "./shared-publisher.ts";
import type { SourceProgress } from "./source-worker.ts";
import type { WorkerStatus } from "./mining-worker.ts";

export const LEGACY_ADOPTED_REASON = "LEGACY_ADOPTED";
export const LEGACY_MIGRATED_RUN = "legacy-migrated";
const SEED_CHUNK = 250;

export type LegacyEntry = {
  name: string;
  config: LegacyCountyConfig;
};

/** The county in `dataGroups` mode that takes the remaining legacy groups. */
export type JoinedCounty = { name: string; config: SharedInputCountyConfig };

export type LegacyMigrationCandidate = {
  /** The settings of the running county that the entries join, as applied. */
  joins?: RawCounty;
  /** Sources whose progress is written: all, or only those that a join adds. */
  newSources?: string[];
  canonical: CanonicalCounty;
  targetName: string;
  entries: LegacyEntry[];
  plan: CountyPlan;
  countyTreeSha: string;
  rawCounty: RawCounty;
  checkedCounty: SharedInputCountyConfig;
  sourceEntries: Record<string, LegacyEntry[]>;
};

export type CandidateProbeResult =
  | { kind: "candidate"; candidate: LegacyMigrationCandidate }
  | { kind: "incompatible"; reason?: string }
  | { kind: "transient" };

type SourceRetry = NonNullable<SourceProgress["retries"]>[number];

export type LegacySourceSnapshot = {
  prepareStatus?: WorkerStatus & {
    pass?: string;
    retries?: SourceRetry[];
  };
  harvestProgress?: {
    cursor?: string;
    recent?: Window;
    lastRecent?: string;
  } | null;
  harvestCursor?: string | null;
};

const sha256Hex = (data: string) =>
  createHash("sha256").update(data).digest("hex");

export const legacyEntriesDigest = (
  entries: readonly LegacyEntry[],
  into?: JoinedCounty,
) =>
  sha256Hex(
    JSON.stringify(
      [...entries, ...(into ? [into] : [])]
        .map((e) => [e.name, e.config])
        .sort(([a], [b]) => (String(a) < String(b) ? -1 : 1)),
    ),
  ).slice(0, 16);

function isEligibleLegacyEntry(
  cfg: Config,
  name: string,
  c: LegacyCountyConfig,
): CanonicalCounty | null {
  if (!c.enabled) return null;
  if (c.owner !== cfg.nodeId) return null;
  // Custom local workflow ZIPs do not come from cli-configurations.
  if (c.prepare && !c.prepare.source) return null;
  // CLI prepare in dataGroups mode rejects camoucat and SSM login.
  if (c.browser?.engine === "camoucat" || c.login) return null;
  const resolved = resolveCounty(name, c);
  if (!resolved.fips || !resolved.county) return null;
  return {
    state: c.state,
    county: resolved.county,
    scriptCounty: resolved.scriptCounty,
    fips: resolved.fips,
  };
}

export type LegacyCountyGroup = {
  canonical: CanonicalCounty;
  entries: LegacyEntry[];
  into?: JoinedCounty;
};

/**
 * Groups eligible enabled legacy entries by canonical FIPS, with the enabled
 * dataGroups entry of that county, if any, which they join.
 */
export function groupEligibleLegacyCounties(
  cfg: Config,
): Map<string, LegacyCountyGroup> {
  const shared = new Map<string, JoinedCounty>();
  for (const [name, config] of Object.entries(cfg.counties)) {
    if (!config.enabled || !isSharedInputCounty(config)) continue;
    const resolved = resolveCounty(name, config);
    if (resolved.fips) shared.set(resolved.fips, { name, config });
  }
  const byFips = new Map<string, LegacyCountyGroup>();
  for (const [name, c] of Object.entries(cfg.counties)) {
    if (isSharedInputCounty(c)) continue;
    const canonical = isEligibleLegacyEntry(cfg, name, c);
    if (!canonical) continue;
    const into = shared.get(canonical.fips);
    if (into && into.config.owner !== cfg.nodeId) continue;
    let bucket = byFips.get(canonical.fips);
    if (!bucket) {
      bucket = { canonical, entries: [], ...(into && { into }) };
      byFips.set(canonical.fips, bucket);
    }
    bucket.entries.push({ name, config: c });
  }
  // Skip any FIPS with duplicate enabled legacy entries for the same dataGroup.
  for (const [fips, { entries, into }] of byFips) {
    const groups = [
      ...entries.map((e) => e.config.dataGroup),
      ...(into?.config.dataGroups ?? []),
    ].map((group) => group.toLowerCase());
    if (new Set(groups).size !== groups.length) byFips.delete(fips);
  }
  return byFips;
}

const groupsForSource = (plan: CountyPlan, sourceId: string) =>
  new Set(
    datasetsForSource(plan, sourceId).flatMap((d) =>
      d.transforms.map((t) => t.publicationGroup),
    ),
  );

function mergeParams(entries: LegacyEntry[]): Record<string, unknown> | null {
  const merged: Record<string, unknown> = {};
  for (const { config } of entries) {
    const own = { ...config.params, ...config.prepare?.params };
    for (const [key, value] of Object.entries(own)) {
      if (
        Object.hasOwn(merged, key) &&
        JSON.stringify(merged[key]) !== JSON.stringify(value)
      )
        return null;
      merged[key] = value;
    }
  }
  return merged;
}

function sameValue(values: unknown[]): boolean {
  if (values.length <= 1) return true;
  const first = JSON.stringify(values[0]);
  return values.every((v) => JSON.stringify(v) === first);
}

const BROWSER_KEYS = [
  "browser",
  "browserPath",
  "profileDir",
  "operatorBrowser",
  "interactiveBrowser",
  "browserSearchUrl",
  "browserPdfRedirect",
] as const;

/** The dates of a list source. Null if there are none or they disagree. */
function mergeSchedules(
  matched: LegacyEntry[],
): Pick<LegacyCountyConfig, "recent" | "backfill"> | null {
  const recents = matched
    .map((e) => e.config.recent)
    .filter((x): x is NonNullable<LegacyCountyConfig["recent"]> => !!x);
  const backfills = matched
    .map((e) => e.config.backfill)
    .filter((x): x is NonNullable<LegacyCountyConfig["backfill"]> => !!x);
  if (!recents.length && !backfills.length) return null;
  const schedule: Pick<LegacyCountyConfig, "recent" | "backfill"> = {};
  if (recents.length) {
    const tz = recents[0].timeZone;
    if (recents.some((r) => r.timeZone !== tz)) return null;
    schedule.recent = {
      timeZone: tz,
      runAt: recents[0].runAt,
      lookbackDays: Math.max(...recents.map((r) => r.lookbackDays)),
    };
  }
  if (backfills.length) {
    if (!sameValue(backfills.map((b) => b.pass))) return null;
    schedule.backfill = {
      startFrom: backfills
        .map((b) => b.startFrom)
        .sort()
        .at(-1)!,
      through: backfills
        .map((b) => b.through)
        .sort()
        .at(0)!,
      pass: backfills[0].pass,
    };
  }
  return schedule;
}

const consentsTo = ({ hosts }: { hosts: string[] }, host: string) =>
  hosts.some((h) => h.toLowerCase() === host.toLowerCase());

/** Whether the running county's settings name the source already. */
const isSet = (joins: RawCounty | undefined, sourceId: string) =>
  Object.hasOwn(Object(joins?.sources), sourceId);

/** Whether the entry has mined this site itself, so its progress is the site's. */
const minesHost = ({ config }: LegacyEntry, host: string) =>
  !config.prepare?.source ||
  config.prepare.source.toLowerCase() === host.toLowerCase();

/**
 * A site that the manifest has added to a group since the legacy entry was
 * made. It is listed from the beginning, over the same dates. Settings made for
 * the entry's own site, such as params and pacing, do not apply to it.
 */
function buildAddedSource(
  plannedHost: string,
  plannedMode: "direct" | "list" | "bulk",
  matched: LegacyEntry[],
  now: number,
): Record<string, unknown> | null {
  if (plannedMode !== "list" || matched.some((e) => e.config.prepare?.list))
    return null;
  const schedule = mergeSchedules(matched);
  if (!schedule) return null;
  const { recent, backfill } = schedule;
  // The entry's first day can be long ago, and `recent` looks back only days.
  // So the backfill gets all days before today, and `recent` goes on from today.
  if (recent && backfill) {
    const { timeZone } = recent;
    const today = new Date(now).toLocaleDateString("sv-SE", { timeZone });
    backfill.startFrom = day(today, -1);
  }
  return { hosts: [plannedHost], ...schedule };
}

function buildSourceOverride(
  plannedHost: string,
  plannedMode: "direct" | "list" | "bulk",
  matched: LegacyEntry[],
): Record<string, unknown> | null {
  if (!matched.length) return null;

  if (!matched.every((e) => minesHost(e, plannedHost))) return null;

  const override: Record<string, unknown> = { hosts: [plannedHost] };
  // Preserve legacy SitePacer key when unambiguous so daily caps and active
  // challenge holds carry over across migration.
  const sites = matched.map((e) => e.config.site);
  if (sameValue(sites)) override.site = sites[0];

  if (plannedMode === "direct") {
    const lists = matched.map((e) => e.config.prepare?.list);
    if (lists.some((l) => !l) || !sameValue(lists)) return null;
    override.list = lists[0];
  } else if (plannedMode === "list") {
    if (matched.some((e) => e.config.prepare?.list)) return null;
    const schedule = mergeSchedules(matched);
    if (!schedule) return null;
    Object.assign(override, schedule);
  } else {
    if (matched.some((e) => e.config.recent || e.config.backfill)) return null;
    const lists = matched
      .map((e) => e.config.prepare?.list)
      .filter((x): x is string => !!x);
    if (lists.length && !sameValue(lists)) return null;
    if (lists.length) override.list = lists[0];
  }

  const params = mergeParams(matched);
  if (!params) return null;
  if (Object.keys(params).length) override.params = params;

  const batchSizes = matched
    .map((e) => e.config.prepare?.batchSize)
    .filter((x): x is number => x !== undefined);
  if (batchSizes.length) override.batchSize = Math.max(...batchSizes);

  const timeouts = matched
    .map((e) => e.config.prepare?.timeoutMs)
    .filter((x): x is number => x !== undefined);
  if (timeouts.length) override.timeoutMs = Math.max(...timeouts);

  override.retryMs = Math.max(...matched.map((e) => e.config.retryMs));

  const pacing: Record<string, unknown> = {
    minGapMs: Math.max(...matched.map((e) => e.config.pacing.minGapMs)),
    clearChallenge: Math.max(
      ...matched.map((e) => e.config.pacing.clearChallenge),
    ),
  };
  const dailyCaps = matched
    .map((e) => e.config.pacing.dailyCap)
    .filter((x): x is number => x !== undefined);
  if (dailyCaps.length) pacing.dailyCap = Math.min(...dailyCaps);
  if (matched.some((e) => e.config.pacing.fixedGap)) pacing.fixedGap = true;
  const groups = matched
    .map((e) => e.config.pacing.group)
    .filter(
      (x): x is NonNullable<LegacyCountyConfig["pacing"]["group"]> => !!x,
    );
  if (groups.length) {
    if (!sameValue(groups)) return null;
    pacing.group = groups[0];
  }
  const hasBrowser = matched.some(
    (e) =>
      e.config.browser ||
      e.config.browserPath ||
      e.config.profileDir ||
      e.config.interactiveBrowser,
  );
  if (hasBrowser) {
    pacing.concurrency = 1;
  } else {
    const explicitConcurrency = Math.max(
      ...matched.map((e) => e.config.pacing.concurrency),
    );
    if (explicitConcurrency > 1) pacing.concurrency = explicitConcurrency;
  }
  override.pacing = pacing;

  if (matched.some((e) => e.config.requiresDisclaimer))
    override.requiresDisclaimer = true;

  for (const key of BROWSER_KEYS) {
    const vals = matched
      .map((e) => e.config[key])
      .filter((v) => v !== undefined);
    if (!vals.length) continue;
    if (!sameValue(vals)) return null;
    override[key] = vals[0];
  }

  return override;
}

/**
 * Merges publish blocks across consolidated legacy entries. Refuses if entries
 * disagree on `enabled`, `dryRun`, `atlasRepo`, or `allowReplace` so a merge
 * never silently turns a live group into dry-run or a disabled group live.
 */
function buildPublishOverride(
  entries: LegacyEntry[],
  into?: JoinedCounty,
): { ok: true; publish?: Record<string, unknown> } | { ok: false } {
  const states = [...entries, ...(into ? [into] : [])].map((e) => ({
    enabled: e.config.publish?.enabled ?? false,
    dryRun: e.config.publish?.dryRun ?? true,
    allowReplace: e.config.publish?.allowReplace ?? false,
    atlasRepo: e.config.publish?.atlasRepo ?? "elephant-xyz/atlas",
    verificationId: e.config.publish?.verificationId,
  }));
  if (
    !sameValue(states.map((s) => s.enabled)) ||
    !sameValue(states.map((s) => s.dryRun)) ||
    !sameValue(states.map((s) => s.allowReplace)) ||
    !sameValue(states.map((s) => s.atlasRepo)) ||
    !sameValue(states.map((s) => s.verificationId))
  )
    return { ok: false };
  const pubs = entries
    .map((e) => e.config.publish)
    .filter((p): p is NonNullable<LegacyCountyConfig["publish"]> => !!p);
  if (!pubs.length) return { ok: true };
  const schedule = pubs.find((p) => p.schedule)?.schedule;
  const publish: Record<string, unknown> = {
    enabled: states[0].enabled,
    dryRun: states[0].dryRun,
    atlasRepo: states[0].atlasRepo,
    allowReplace: states[0].allowReplace,
    timeoutMs: Math.max(...pubs.map((p) => p.timeoutMs)),
  };
  if (states[0].verificationId)
    publish.verificationId = states[0].verificationId;
  if (schedule) publish.schedule = schedule;
  if (pubs.some((p) => p.onBackfillEnd)) publish.onBackfillEnd = true;
  return { ok: true, publish };
}

/**
 * Classifies CLI `planCounty` failures: a non-zero structured CLI report means
 * the manifest is absent or incompatible; an exec/timeout/network throw is
 * transient and should be retried rather than cached as rejected.
 */
async function probePlan(
  pinned: Cli,
  canonical: CanonicalCounty,
  subset: LegacyEntry[],
  into?: JoinedCounty,
): Promise<
  | { kind: "plan"; plan: CountyPlan }
  | { kind: "incompatible" }
  | { kind: "transient" }
> {
  const probeConfig = {
    state: canonical.state,
    fips: canonical.fips,
    dataGroups: [
      ...(into?.config.dataGroups ?? []),
      ...subset.map((e) => e.config.dataGroup),
    ],
  } as SharedInputCountyConfig;
  try {
    return {
      kind: "plan",
      plan: await planCounty(pinned, into?.name ?? subset[0].name, probeConfig),
    };
  } catch (e) {
    const msg = e instanceof Error ? e.message : String(e);
    return { kind: isTransientPlanError(msg) ? "transient" : "incompatible" };
  }
}

/**
 * Probes `planCounty` at `headSha` for the given legacy entries on one FIPS,
 * builds the candidate `SharedInputCountyConfig`, and validates it against
 * `checkConfig` and `validatePlannedCounty` without mutating any state.
 */
export async function buildLegacyMigrationCandidate(o: {
  cfg: Config;
  rawConfig: RawConfig;
  canonical: CanonicalCounty;
  entries: LegacyEntry[];
  /** The running county that they join, and its plan. */
  into?: JoinedCounty & { plan: CountyPlan };
  headSha: string;
  countyTreeSha: string;
  cli: Cli;
  now?: number;
}): Promise<CandidateProbeResult> {
  const { cfg, rawConfig, canonical, entries, into, headSha, countyTreeSha } =
    o;
  const pinned = pinnedCli(o.cli, headSha);

  let chosen = entries;
  let probed = await probePlan(pinned, canonical, chosen, into);
  if (probed.kind === "transient") return { kind: "transient" };
  if (probed.kind === "incompatible" && entries.length > 1) {
    const supported: LegacyEntry[] = [];
    for (const entry of entries) {
      const single = await probePlan(pinned, canonical, [entry], into);
      if (single.kind === "transient") return { kind: "transient" };
      if (single.kind === "plan") supported.push(entry);
    }
    if (!supported.length) return { kind: "incompatible" };
    chosen = supported;
    probed = await probePlan(pinned, canonical, chosen, into);
    if (probed.kind !== "plan") return { kind: probed.kind };
  }
  if (probed.kind !== "plan") return { kind: "incompatible" };
  const { plan } = probed;
  const chosenGroups = new Set(chosen.map((e) => e.config.dataGroup));
  // Unattended migration only supports direct/list sources without offline
  // multi-source assembly (legacy single-group data has no assembled inputs).
  if (
    Object.keys(plan.sources).some((sourceId) =>
      datasetsForSource(plan, sourceId).some(
        ({ datasetId, transforms }) =>
          plan.datasets[datasetId].assemble &&
          transforms.some((t) => chosenGroups.has(t.publicationGroup)),
      ),
    )
  )
    return { kind: "incompatible" };

  const allHosts = [
    ...new Set([
      ...(into?.config.hosts ?? []),
      ...chosen.flatMap((e) => e.config.hosts),
    ]),
  ].sort();

  const sourceOverrides: Record<string, Record<string, unknown>> = {};
  const sourceEntries: Record<string, LegacyEntry[]> = {};
  const newSources: string[] = [];
  const carried = new Set<LegacyEntry>();
  for (const [sourceId, planned] of Object.entries(plan.sources)) {
    const depGroups = groupsForSource(plan, sourceId);
    const matched = chosen.filter((e) => depGroups.has(e.config.dataGroup));
    if (into && Object.hasOwn(into.plan.sources, sourceId)) {
      // The running county has progress of its own there, which would not fit.
      if (matched.length) return { kind: "incompatible" };
      // The entries' hosts do not count for the running county's own groups.
      if (!consentsTo(resolveSourceConfig(into.config, sourceId), planned.host))
        return { kind: "incompatible" };
      continue;
    }
    // A source that the running county's own groups gained comes with the next
    // update of its scripts. It is not for the entries to agree to.
    if (into && matched.length !== depGroups.size)
      return { kind: "incompatible" };
    // Every matched entry must have individually consented to this planned host
    // (never widen entry A's host consent using entry B's hosts).
    const refuses = matched.find((e) => !consentsTo(e.config, planned.host));
    if (refuses)
      return {
        kind: "incompatible",
        reason: `${planned.host} is not in the hosts of ${refuses.name}. To mine it, add it there and apply ${refuses.name}`,
      };
    const mined = matched.filter((e) => minesHost(e, planned.host));
    const override = mined.length
      ? buildSourceOverride(planned.host, planned.mode, matched)
      : buildAddedSource(
          planned.host,
          planned.mode,
          matched,
          o.now ?? Date.now(),
        );
    if (!override) return { kind: "incompatible" };
    sourceOverrides[sourceId] = override;
    sourceEntries[sourceId] = mined;
    newSources.push(sourceId);
    for (const entry of mined) carried.add(entry);
  }
  // Without the entry's own site its progress has nowhere to go.
  if (chosen.some((e) => !carried.has(e))) return { kind: "incompatible" };

  const joins = into && rawConfig.counties[into.name];
  const pubResult = buildPublishOverride(chosen, into);
  if (!pubResult.ok) {
    const names = [...chosen, ...(into ? [into] : [])].map((e) => e.name);
    const reason = `the publish settings of ${names.join(" and ")} differ`;
    return { kind: "incompatible", reason };
  }
  if (into && !joins) return { kind: "incompatible" };

  const targetName = into?.name ?? chosen[0].name;
  const { enabled: _on, ...joinedRaw } = joins ?? {};
  const dataGroups = chosen.map((e) => e.config.dataGroup).sort();
  const rawCounty = (
    into
      ? {
          ...joinedRaw,
          hosts: allHosts,
          dataGroups: [...into.config.dataGroups, ...dataGroups],
          // What the operator has already set for a new source counts.
          sources: {
            ...sourceOverrides,
            ...(joins?.sources as Record<string, unknown> | undefined),
          },
        }
      : {
          owner: cfg.nodeId,
          generation: Math.max(...chosen.map((e) => e.config.generation)),
          state: canonical.state,
          fips: canonical.fips,
          hosts: allHosts,
          dataGroups,
          sources: sourceOverrides,
          retryMs: Math.max(...chosen.map((e) => e.config.retryMs)),
          ...(pubResult.publish ? { publish: pubResult.publish } : {}),
        }
  ) as RawCounty;

  const nextCounties = { ...rawConfig.counties };
  for (const e of chosen) delete nextCounties[e.name];
  nextCounties[targetName] = { ...rawCounty, enabled: true };
  let checkedCfg: Config;
  try {
    checkedCfg = checkConfig({ ...rawConfig, counties: nextCounties });
  } catch {
    return { kind: "incompatible" };
  }
  const checkedCounty = checkedCfg.counties[targetName];
  if (!checkedCounty || !isSharedInputCounty(checkedCounty))
    return { kind: "incompatible" };
  // A new source inherits the running county's settings. Those were made for
  // other sites, so refuse any that the entries do not have.
  if (into)
    for (const sourceId of newSources) {
      if (isSet(joins, sourceId)) continue;
      const resolved = resolveSourceConfig(checkedCounty, sourceId);
      const override = sourceOverrides[sourceId];
      const same = (key: string, value: unknown) =>
        isDeepStrictEqual(value, override[key]);
      if (
        !isDeepStrictEqual(resolved.params, override.params ?? {}) ||
        (resolved.recent && !override.recent) ||
        (resolved.backfill && !override.backfill) ||
        resolved.login ||
        !BROWSER_KEYS.every((key) => same(key, resolved[key]) || !resolved[key])
      )
        return { kind: "incompatible" };
    }
  try {
    await validatePlannedCounty(checkedCfg, targetName, checkedCounty, plan);
  } catch {
    return { kind: "incompatible" };
  }

  return {
    kind: "candidate",
    candidate: {
      canonical,
      targetName,
      entries: chosen,
      plan,
      countyTreeSha,
      rawCounty,
      checkedCounty,
      sourceEntries,
      newSources,
      ...(joins && { joins }),
    },
  };
}

/**
 * Count untransformed raw prepared ZIPs for a legacy `prepare:` entry.
 */
export async function pendingPrepareTransforms(
  root: string,
  entry: LegacyEntry,
): Promise<number> {
  if (!entry.config.prepare) return 0;
  const county = { ...entry.config, county: entry.name } as LegacyCounty;
  const { prepareRoot, work } = paths(root, county);
  return pendingTransforms(prepareRoot, work);
}

/**
 * Checks whether a legacy archive/mortgage entry has archived PDFs that still
 * need to be built by `MortgagePublisher` (or unmerged page sets).
 */
export async function pendingMortgageDocs(
  root: string,
  store: MortgageOptions["store"],
  entry: LegacyEntry,
): Promise<"ready" | "needs-build" | "blocked"> {
  if (entry.config.prepare) return "ready";
  const { docs, held } = await collectDocuments(
    store,
    entry.config.state,
    entry.name,
  );
  if (held.length > 0) return "blocked";
  if (!docs.length) return "ready";

  const work = join(root, "publish", entry.name);
  const progress = await readJson<MortgageProgress>(join(work, "state.json"), {
    loans: {},
  });
  for (const doc of docs) {
    const s = progress.loans[doc.key];
    const done =
      s &&
      (!progress.plan?.inputs || s.input === progress.plan.inputs[doc.key]) &&
      (s.error || existsSync(join(work, "loans", doc.key, "transformed.zip")));
    if (!done) return entry.config.publish?.enabled ? "needs-build" : "blocked";
  }
  return "ready";
}

async function readCompletedListRows(
  root: string,
  entry: LegacyEntry,
): Promise<Set<string>> {
  const county = { ...entry.config, county: entry.name } as LegacyCounty;
  const { prepareRoot, work } = paths(root, county);
  const rows = await fetchedRows(
    join(prepareRoot, ".completed", "list-fetched.jsonl"),
  );
  if (!rows.size) return rows;

  const failed = new Set(
    await readJson<string[]>(join(work, "failed.json"), []),
  );
  if (!failed.size) return rows;
  for (const runDir of await listDir(prepareRoot)) {
    if (!runDir.startsWith("list-")) continue;
    const rowsText = await readFile(
      join(prepareRoot, runDir, "rows.jsonl"),
      "utf8",
    ).catch(() => "");
    if (!rowsText) continue;
    const lines = rowsText.split("\n").filter((l) => l.trim());
    for (let i = 0; i < lines.length; i++) {
      if (failed.has(`${runDir}-${recordStem(i + 1)}.zip`))
        rows.delete(lines[i]);
    }
  }
  return rows;
}

const legacySeedMarkerPath = (root: string, fips: string) =>
  join(root, "counties", `${fips}.legacy-seeded.json`);

/** Names the sources that a join has written, so that it can write them again. */
const legacyJoinMarkerPath = (root: string, fips: string) =>
  join(root, "counties", `${fips}.legacy-joined.json`);

/**
 * Seeds `data/counties/<fips>.sqlite` in bounded chunks from drained legacy
 * entries, writes SharedPublisher adoption hints, and marks the county DB as
 * migrated. Refuses if a county DB was already migrated independently so an
 * older dataGroups database can never silently skip seeding.
 *
 * Migration leaves legacy directories untouched on disk; garbage collection
 * reclaims them after SharedPublisher adopts and verifies them and
 * `adoptedLegacyHours` elapses (unless `adoptedLegacyHours: null`).
 */
async function readRunFetchedRows(
  root: string,
  entry: LegacyEntry,
  runId: string,
): Promise<Set<string>> {
  const runDir = join(
    root,
    "prepare",
    entry.name,
    groupKey(entry.config.dataGroup),
    runId,
  );
  const saved = await readJson<{
    next?: number;
    failed?: { record: number }[];
    ready?: number;
  } | null>(join(runDir, "progress.json"), null);
  if (!saved?.next) return new Set();
  const text = await readFile(join(runDir, "rows.jsonl"), "utf8").catch((e) => {
    if ((e as NodeJS.ErrnoException).code !== "ENOENT") throw e;
    return "";
  });
  const lines = text.split("\n").filter(Boolean);
  const pending = new Set((saved.failed ?? []).map((f) => f.record));
  if (saved.ready) pending.add(saved.ready);
  const out = new Set<string>();
  for (let n = 1; n <= Math.min(saved.next, lines.length); n++) {
    if (!pending.has(n)) out.add(lines[n - 1]);
  }
  return out;
}

const intersectRows = (sets: Set<string>[]): string[] => {
  if (!sets.length) return [];
  const common = new Set(sets[0]);
  for (let i = 1; i < sets.length; i++) {
    for (const row of common) if (!sets[i].has(row)) common.delete(row);
  }
  return [...common].sort();
};

export async function commitLegacyDbMigration(o: {
  root: string;
  candidate: LegacyMigrationCandidate;
  snapshots: Record<string, LegacySourceSnapshot>;
  now?: number;
}): Promise<void> {
  const { root, candidate, snapshots } = o;
  const now = o.now ?? Date.now();
  const { canonical, plan, entries, sourceEntries, joins } = candidate;
  // The fleet may still hold a candidate of the release before joins.
  const newSources = candidate.newSources ?? Object.keys(plan.sources);
  const { fips } = canonical;

  // 1. Gather per-source state before opening the DB.
  const seededRuns: { sourceId: string; runId: string; rows: string[] }[] = [];
  const progressBySource = new Map<string, SourceProgress>();

  for (const sourceId of newSources) {
    const planned = plan.sources[sourceId];
    const matched = sourceEntries[sourceId] ?? [];
    const base: SourceProgress = {
      sourceId,
      mode: planned.mode,
      host: planned.host,
      configCommit: plan.configCommit,
    };
    if (planned.mode === "direct") {
      const sets = await Promise.all(
        matched.map((entry) => readCompletedListRows(root, entry)),
      );
      seededRuns.push({
        sourceId,
        runId: LEGACY_MIGRATED_RUN,
        rows: intersectRows(sets),
      });
      progressBySource.set(sourceId, base);
    } else if (planned.mode === "list") {
      const cursors: string[] = [];
      const lastRecents: string[] = [];
      const retriesByRun = new Map<string, SourceRetry>();
      // Days that are not finished: the new worker lists them again.
      const openRuns = new Set<string>();
      let pass: string | undefined;
      let recent: (Window & { through: string }) | undefined;
      for (const entry of matched) {
        const snap = snapshots[entry.name];
        if (entry.config.prepare) {
          const ps = snap?.prepareStatus;
          if (ps?.cursor) cursors.push(ps.cursor);
          if (ps?.lastRecent) lastRecents.push(ps.lastRecent);
          if (ps?.pass && !pass) pass = ps.pass;
          if (ps?.recent && !recent) recent = ps.recent;
          if (ps?.cursor && ps.pass)
            openRuns.add(`${ps.cursor}-backfill-${ps.pass}`);
          if (ps?.recent)
            openRuns.add(`${ps.recent.to}-recent-${ps.recent.through}`);
          for (const r of ps?.retries ?? []) {
            if (r.run.startsWith("list-") || r.run.startsWith("bulk-"))
              continue;
            openRuns.add(r.run);
            const prev = retriesByRun.get(r.run);
            if (!prev || r.due < prev.due) retriesByRun.set(r.run, r);
          }
        } else {
          const hp = snap?.harvestProgress;
          if (snap?.harvestCursor) {
            cursors.push(snap.harvestCursor);
            if (entry.config.backfill?.pass && !pass)
              pass = entry.config.backfill.pass;
          }
          if (hp?.lastRecent) lastRecents.push(hp.lastRecent);
        }
      }
      const cursor = cursors.sort().at(-1);
      // For an added site see buildAddedSource: no day twice, none left out.
      if (!matched.length && !isSet(joins, sourceId)) {
        const own = resolveSourceConfig(candidate.checkedCounty, sourceId);
        if (own.recent && own.backfill)
          lastRecents.push(day(own.backfill.startFrom, 1));
      }
      const lastRecent = lastRecents.sort().at(0);
      const retries = [...retriesByRun.values()];
      const prepareMatched = matched.filter((e) => e.config.prepare);
      for (const runId of openRuns) {
        const sets = await Promise.all(
          prepareMatched.map((entry) => readRunFetchedRows(root, entry, runId)),
        );
        const rows = intersectRows(sets);
        if (rows.length) seededRuns.push({ sourceId, runId, rows });
      }
      progressBySource.set(sourceId, {
        ...base,
        ...(pass ? { pass } : {}),
        ...(cursor ? { cursor } : {}),
        ...(lastRecent ? { lastRecent } : {}),
        ...(recent ? { recent } : {}),
        ...(retries.length ? { retries } : {}),
      });
    } else {
      progressBySource.set(sourceId, base);
    }
  }

  // 2. Guard against clobbering an independently migrated county DB. If our own
  // earlier legacy-migration attempt created this DB (marker file present),
  // clear prior legacy-migrated rows and re-seed cleanly.
  const markerPath = legacySeedMarkerPath(root, fips);
  const db = openCountyDb(root, fips);
  try {
    const existingCounty = db.select().from(countyTable).get();
    const joinPath = legacyJoinMarkerPath(root, fips);
    const joined = joins
      ? await readJson<{ sources: string[] }>(joinPath, { sources: [] })
      : null;
    if (joined) {
      if (!existingCounty?.migratedAt)
        throw Error(`County database ${fips} is not in use yet`);
      const foreign = newSources.filter(
        (id) =>
          !joined.sources.includes(id) &&
          (db.$count(sources, eq(sources.sourceId, id)).sync() ||
            db.$count(records, eq(records.sourceId, id)).sync()),
      );
      if (foreign.length)
        throw Error(
          `County database ${fips} has progress of ${foreign.join(", ")} already; refusing unattended legacy overwrite`,
        );
      await writeJson(joinPath, {
        sources: [...new Set([...joined.sources, ...newSources])],
      });
    } else if (existingCounty?.migratedAt) {
      const priorMarker = await readJson<{ legacySeeded?: boolean } | null>(
        markerPath,
        null,
      );
      if (!priorMarker?.legacySeeded) {
        throw Error(
          `County database ${fips} was already migrated independently; refusing unattended legacy overwrite`,
        );
      }
    }

    // 3. Write SharedPublisher legacy adoption hints only after the DB guard passes.
    for (const entry of entries) {
      const gKey = groupKey(entry.config.dataGroup);
      await mkdir(join(root, "publish-shared", fips, gKey), {
        recursive: true,
      });
      const hint: LegacyAdoptionHint = {
        version: 1,
        kind: entry.config.prepare ? "prepare" : "mortgage",
        entryName: entry.name,
        owner: candidate.checkedCounty.owner,
        fips,
        groupKey: gKey,
      };
      await writeJson(legacyAdoptionHintPath(root, fips, gKey), hint);
    }

    const countyRow = {
      state: canonical.state,
      county: canonical.county,
      scriptCounty: canonical.scriptCounty,
      configCommit: plan.configCommit,
    };
    db.transaction(
      (tx) => {
        // A running county keeps its version until the fleet switches it.
        if (!joins)
          tx.insert(countyTable)
            .values({ fips, ...countyRow })
            .onConflictDoUpdate({
              target: countyTable.fips,
              set: countyRow,
            })
            .run();

        // Remove any prior legacy-migrated seed rows so re-seeding after
        // additional legacy fetches cannot collide on index or leave orphans.
        const priorAdopted = tx
          .select({ archiveId: steps.archiveId })
          .from(steps)
          .where(eq(steps.reason, LEGACY_ADOPTED_REASON));
        // A running county can have such rows of an earlier migration.
        const ofJoin = joins
          ? tx
              .select({ archiveId: records.archiveId })
              .from(records)
              .where(inArray(records.sourceId, newSources))
          : undefined;
        const priorSteps = and(
          eq(steps.reason, LEGACY_ADOPTED_REASON),
          ofJoin && inArray(steps.archiveId, ofJoin),
        );
        const prior = tx
          .select({ archiveId: steps.archiveId })
          .from(steps)
          .where(priorSteps)
          .all();
        tx.delete(records)
          .where(
            and(
              joins ? inArray(records.sourceId, newSources) : undefined,
              or(
                eq(records.runId, LEGACY_MIGRATED_RUN),
                inArray(records.archiveId, priorAdopted),
              ),
            ),
          )
          .run();
        if (joins) {
          for (const { archiveId } of prior)
            tx.delete(steps).where(eq(steps.archiveId, archiveId)).run();
          // An attempt at another version must not be the one to continue from.
          tx.delete(sources).where(inArray(sources.sourceId, newSources)).run();
        } else tx.delete(steps).where(priorSteps).run();

        for (const [sourceId, progress] of progressBySource) {
          tx.insert(sources)
            .values({
              sourceId,
              configCommit: plan.configCommit,
              progress,
            })
            .onConflictDoUpdate({
              target: [sources.sourceId, sources.configCommit],
              set: { progress },
            })
            .run();
        }
      },
      { behavior: "immediate" },
    );

    // Seed direct CSV rows and already-fetched rows of unfinished days
    // in bounded chunks so large lists never stall the event loop or Restate.
    for (const { sourceId, runId, rows } of seededRuns) {
      if (!rows.length) continue;
      const consumers = sourceConsumersFromPlan(plan, sourceId);
      for (let start = 0; start < rows.length; start += SEED_CHUNK) {
        const slice = rows.slice(start, start + SEED_CHUNK);
        db.transaction(
          (tx) => {
            for (let offset = 0; offset < slice.length; offset++) {
              const row = slice[offset];
              const recordIndex = start + offset + 1;
              const recordKey = sourceRecordKey({ sourceId, row });
              const archiveId = sourceArchiveKey({
                fips,
                configCommit: plan.configCommit,
                sourceId,
                runId,
                recordIndex,
              });
              const location = sourceArtifactKey({
                fips,
                configCommit: plan.configCommit,
                sourceId,
                runId,
                recordIndex,
              });
              tx.insert(records)
                .values({
                  archiveId,
                  kind: "source",
                  configCommit: plan.configCommit,
                  sourceId,
                  runId,
                  recordIndex,
                  recordKey,
                  row,
                  location,
                  sha256: sha256Hex(row),
                  bytes: 0,
                  registeredAt: now,
                  cleanupPhase: "deleted",
                  cleanupAlreadyMissing: true,
                  cleanupUpdatedAt: now,
                })
                .onConflictDoNothing()
                .run();

              for (const spec of consumers) {
                if (spec.kind !== "transform") continue;
                tx.insert(steps)
                  .values({
                    archiveId,
                    configCommit: plan.configCommit,
                    consumerId: `transform:${spec.datasetId}:${spec.transformId}`,
                    kind: "transform",
                    datasetId: spec.datasetId,
                    transformId: spec.transformId,
                    publicationGroup: spec.publicationGroup,
                    assembler: null,
                    status: "skipped",
                    attempts: 0,
                    reason: LEGACY_ADOPTED_REASON,
                    updatedAt: now,
                    completedAt: now,
                  })
                  .onConflictDoNothing()
                  .run();
              }
            }
          },
          { behavior: "immediate" },
        );
        await breathe();
      }
    }

    if (joins) return;
    await writeJson(markerPath, {
      legacySeeded: true,
      configCommit: plan.configCommit,
      migratedAt: now,
    });
    db.update(countyTable)
      .set({ migratedAt: now })
      .where(eq(countyTable.fips, fips))
      .run();
  } finally {
    db.$client.close();
  }
}
