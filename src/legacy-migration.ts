// Unattended migration of legacy single-group counties (CLI `prepare.source`
// and archive/mortgage `HarvestCounty` / `MortgagePublisher`) to shared-input
// `dataGroups` mode once a compatible Manifest v1 lands in cli-configurations.
//
// Preserves all downloaded data without re-fetching:
// 1. Stops new legacy downloads and drains any untransformed raw downloads into
//    validated outputs (legacy raw ZIPs/PDFs are not format-compatible with
//    Manifest v1 transforms, whereas validated outputs are).
// 2. Seeds data/counties/<fips>.sqlite with completed CSV rows or date cursors
//    (verified in a second pass) and writes SharedPublisher adoption hints.
// 3. Keeps all legacy data directories and YAML backups intact on disk.
import { createHash } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdir, readFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import { listDir, preparedZips } from "./cli-publish.ts";
import {
  checkConfig,
  isSharedInputCounty,
  slug,
  type Config,
  type LegacyCounty,
  type LegacyCountyConfig,
  type RawConfig,
  type RawCounty,
  type SharedInputCountyConfig,
} from "./config.ts";
import { openCountyDb } from "./county-db.ts";
import {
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
  sourceArchiveKey,
  sourceArtifactKey,
  sourceConsumersFromPlan,
  sourceRecordKey,
  type CanonicalCounty,
} from "./input-state.ts";
import {
  buildLoans,
  collectDocuments,
  groupKey,
  lock,
  plan as planMortgage,
  readJson,
  writeJson,
  type Cli,
  type Options as MortgageOptions,
  type Progress as MortgageProgress,
} from "./mortgage-publish.ts";
import {
  setup as setupMortgage,
  type PublishCounty,
} from "./mortgage-publisher.ts";
import type { CliRelease } from "./elephant-cli.ts";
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

export type LegacyEntry = {
  name: string;
  config: LegacyCountyConfig;
};

export type LegacyMigrationCandidate = {
  canonical: CanonicalCounty;
  targetName: string;
  entries: LegacyEntry[];
  plan: CountyPlan;
  countyTreeSha: string;
  rawCounty: RawCounty;
  checkedCounty: SharedInputCountyConfig;
  sourceEntries: Record<string, LegacyEntry[]>;
};

export type LegacySourceSnapshot = {
  prepareStatus?: WorkerStatus & { pass?: string };
  harvestProgress?: {
    cursor?: string;
    recent?: Window;
    lastRecent?: string;
  } | null;
  harvestCursor?: string | null;
  ledgerQueued?: number;
};

const sha256Hex = (data: string) =>
  createHash("sha256").update(data).digest("hex");

function isEligibleLegacyEntry(
  cfg: Config,
  name: string,
  c: LegacyCountyConfig,
): CanonicalCounty | null {
  if (!c.enabled) return null;
  if (c.owner !== cfg.nodeId) return null;
  if (c.publish?.verificationId) return null;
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

/**
 * Groups eligible enabled legacy entries by canonical FIPS, excluding any FIPS
 * already claimed by an enabled dataGroups entry.
 */
export function groupEligibleLegacyCounties(
  cfg: Config,
): Map<string, { canonical: CanonicalCounty; entries: LegacyEntry[] }> {
  const activeSharedFips = new Set<string>();
  for (const [name, c] of Object.entries(cfg.counties)) {
    if (!c.enabled || !isSharedInputCounty(c)) continue;
    const resolved = resolveCounty(name, c);
    if (resolved.fips) activeSharedFips.add(resolved.fips);
  }
  const byFips = new Map<
    string,
    { canonical: CanonicalCounty; entries: LegacyEntry[] }
  >();
  for (const [name, c] of Object.entries(cfg.counties)) {
    if (isSharedInputCounty(c)) continue;
    const canonical = isEligibleLegacyEntry(cfg, name, c);
    if (!canonical || activeSharedFips.has(canonical.fips)) continue;
    let bucket = byFips.get(canonical.fips);
    if (!bucket) {
      bucket = { canonical, entries: [] };
      byFips.set(canonical.fips, bucket);
    }
    bucket.entries.push({ name, config: c });
  }
  // Skip any FIPS with duplicate enabled legacy entries for the same dataGroup.
  for (const [fips, bucket] of byFips) {
    const groups = bucket.entries.map((e) => e.config.dataGroup.toLowerCase());
    if (new Set(groups).size !== groups.length) byFips.delete(fips);
  }
  return byFips;
}

function chooseTargetName(
  cfg: Config,
  canonical: CanonicalCounty,
  entries: LegacyEntry[],
): string {
  if (entries.length === 1) return entries[0].name;
  const removed = new Set(entries.map((e) => e.name));
  const candidates = [
    canonical.county,
    `${canonical.county}-${canonical.state.toLowerCase()}`,
  ];
  for (const candidate of candidates) {
    if (!slug.safeParse(candidate).success) continue;
    if (!Object.hasOwn(cfg.counties, candidate) || removed.has(candidate))
      return candidate;
  }
  return entries[0].name;
}

function groupsForSource(plan: CountyPlan, sourceId: string): Set<string> {
  const datasetIds = new Set(
    Object.entries(plan.datasets)
      .filter(([, ds]) => ds.sources.includes(sourceId))
      .map(([id]) => id),
  );
  const transformIds = new Set(
    Object.entries(plan.transforms)
      .filter(([, t]) => datasetIds.has(t.dataset))
      .map(([id]) => id),
  );
  const groups = new Set<string>();
  for (const [group, ids] of Object.entries(plan.publications)) {
    if (ids.some((id) => transformIds.has(id))) groups.add(group);
  }
  return groups;
}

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

function buildSourceOverride(
  plannedHost: string,
  plannedMode: "direct" | "list" | "bulk",
  matched: LegacyEntry[],
  consentedHosts: Set<string>,
): Record<string, unknown> | null {
  if (!consentedHosts.has(plannedHost.toLowerCase())) return null;
  if (!matched.length) return null;

  // Every legacy prepare.source entry mapped to this source must match its host.
  for (const { config } of matched) {
    if (
      config.prepare?.source &&
      config.prepare.source.toLowerCase() !== plannedHost.toLowerCase()
    )
      return null;
  }

  const override: Record<string, unknown> = { hosts: [plannedHost] };

  if (plannedMode === "direct") {
    const lists = matched.map((e) => e.config.prepare?.list);
    if (lists.some((l) => !l)) return null;
    if (!sameValue(lists)) return null;
    override.list = lists[0];
  } else if (plannedMode === "list") {
    if (matched.some((e) => e.config.prepare?.list)) return null;
    const recents = matched
      .map((e) => e.config.recent)
      .filter((x): x is NonNullable<LegacyCountyConfig["recent"]> => !!x);
    const backfills = matched
      .map((e) => e.config.backfill)
      .filter((x): x is NonNullable<LegacyCountyConfig["backfill"]> => !!x);
    if (!recents.length && !backfills.length) return null;
    if (recents.length) {
      const tz = recents[0].timeZone;
      if (recents.some((r) => r.timeZone !== tz)) return null;
      override.recent = {
        timeZone: tz,
        runAt: recents[0].runAt,
        lookbackDays: Math.max(...recents.map((r) => r.lookbackDays)),
      };
    }
    if (backfills.length) {
      override.backfill = {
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
  } else {
    // bulk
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

  // Carry over Chrome browser settings if consistent across matched entries.
  const browserKeys = [
    "browser",
    "browserPath",
    "profileDir",
    "operatorBrowser",
    "interactiveBrowser",
    "browserSearchUrl",
    "browserPdfRedirect",
  ] as const;
  for (const key of browserKeys) {
    const vals = matched
      .map((e) => e.config[key])
      .filter((v) => v !== undefined);
    if (!vals.length) continue;
    if (!sameValue(vals)) return null;
    override[key] = vals[0];
  }

  return override;
}

function buildPublishOverride(
  entries: LegacyEntry[],
): Record<string, unknown> | undefined {
  const pubs = entries
    .map((e) => e.config.publish)
    .filter((p): p is NonNullable<LegacyCountyConfig["publish"]> => !!p);
  if (!pubs.length) return undefined;
  const repos = [...new Set(pubs.map((p) => p.atlasRepo))];
  if (repos.length > 1) return undefined;
  const enabled = pubs.some((p) => p.enabled);
  // Conservative: stay dryRun if any migrated entry was dryRun or had publish omitted.
  const dryRun = entries.some(
    (e) => !e.config.publish || e.config.publish.dryRun,
  );
  const allowReplace = entries.every(
    (e) => e.config.publish?.allowReplace === true,
  );
  const schedule = pubs.find((p) => p.schedule)?.schedule;
  const publish: Record<string, unknown> = {
    enabled,
    dryRun,
    atlasRepo: repos[0],
    allowReplace,
    timeoutMs: Math.max(...pubs.map((p) => p.timeoutMs)),
  };
  if (schedule) publish.schedule = schedule;
  if (pubs.some((p) => p.onBackfillEnd)) publish.onBackfillEnd = true;
  return publish;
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
  headSha: string;
  countyTreeSha: string;
  cli: Cli;
}): Promise<LegacyMigrationCandidate | null> {
  const { cfg, rawConfig, canonical, entries, headSha, countyTreeSha } = o;
  const pinned = pinnedCli(o.cli, headSha);

  const probe = async (subset: LegacyEntry[]): Promise<CountyPlan | null> => {
    const probeConfig = {
      state: canonical.state,
      fips: canonical.fips,
      dataGroups: subset.map((e) => e.config.dataGroup),
    } as SharedInputCountyConfig;
    try {
      return await planCounty(pinned, subset[0].name, probeConfig);
    } catch {
      return null;
    }
  };

  let chosen = entries;
  let plan = await probe(chosen);
  if (!plan && entries.length > 1) {
    // Manifest may cover a subset of the legacy entries' dataGroups.
    const supported: LegacyEntry[] = [];
    for (const entry of entries) {
      if (await probe([entry])) supported.push(entry);
    }
    if (!supported.length) return null;
    chosen = supported;
    plan = await probe(chosen);
  }
  if (!plan) return null;

  const consentedHosts = new Set(
    chosen.flatMap((e) => e.config.hosts.map((h) => h.toLowerCase())),
  );
  const allHosts = [...new Set(chosen.flatMap((e) => e.config.hosts))].sort();

  const sourceOverrides: Record<string, Record<string, unknown>> = {};
  const sourceEntries: Record<string, LegacyEntry[]> = {};
  for (const [sourceId, planned] of Object.entries(plan.sources)) {
    const depGroups = groupsForSource(plan, sourceId);
    const matched = chosen.filter((e) => depGroups.has(e.config.dataGroup));
    const override = buildSourceOverride(
      planned.host,
      planned.mode,
      matched,
      consentedHosts,
    );
    if (!override) return null;
    sourceOverrides[sourceId] = override;
    sourceEntries[sourceId] = matched;
  }

  const targetName = chooseTargetName(cfg, canonical, chosen);
  const publish = buildPublishOverride(chosen);
  if (chosen.some((e) => e.config.publish) && !publish) return null;

  const rawCounty: RawCounty = {
    owner: cfg.nodeId,
    generation: Math.max(...chosen.map((e) => e.config.generation)),
    state: canonical.state,
    fips: canonical.fips,
    hosts: allHosts,
    dataGroups: chosen.map((e) => e.config.dataGroup).sort(),
    sources: sourceOverrides,
    retryMs: Math.max(...chosen.map((e) => e.config.retryMs)),
    ...(publish ? { publish } : {}),
  };

  // Validate the full resulting config and planned county before touching anything.
  const nextCounties = { ...rawConfig.counties };
  for (const e of chosen) delete nextCounties[e.name];
  nextCounties[targetName] = { ...rawCounty, enabled: true };
  let checkedCfg: Config;
  try {
    checkedCfg = checkConfig({ ...rawConfig, counties: nextCounties });
  } catch {
    return null;
  }
  const checkedCounty = checkedCfg.counties[targetName];
  if (!checkedCounty || !isSharedInputCounty(checkedCounty)) return null;
  try {
    await validatePlannedCounty(checkedCfg, targetName, checkedCounty, plan);
  } catch {
    return null;
  }

  return {
    canonical,
    targetName,
    entries: chosen,
    plan,
    countyTreeSha,
    rawCounty,
    checkedCounty,
    sourceEntries,
  };
}

/**
 * Whether a legacy `prepare:` entry still has untransformed raw prepared ZIPs
 * that must be transformed before switching to Manifest v1.
 */
export async function pendingPrepareTransforms(
  root: string,
  entry: LegacyEntry,
): Promise<number> {
  if (!entry.config.prepare) return 0;
  const county = { ...entry.config, county: entry.name } as LegacyCounty;
  const { prepareRoot, work } = paths(root, county);
  const zips = await preparedZips(prepareRoot);
  if (!zips.length) return 0;
  const validated = new Set(
    (await listDir(join(work, "validated"))).filter((n) => n.endsWith(".zip")),
  );
  const failed = new Set(
    await readJson<string[]>(join(work, "failed.json"), []),
  );
  let pending = 0;
  for (const zip of zips) {
    const parts = zip.split("/");
    const name = parts.at(-3)! + "-" + parts.at(-1)!;
    if (!validated.has(name) && !failed.has(name)) pending++;
  }
  return pending;
}

/**
 * Checks whether a legacy archive/mortgage entry has archived PDFs that still
 * need to be transformed (or unmerged page sets). Converts a chunk of up to
 * `limit` PDFs when a mortgage package is available.
 *
 * Returns:
 * - `"ready"`: every archived document is already transformed/settled
 * - `"draining"`: made progress transforming a chunk; call again
 * - `"blocked"`: cannot safely convert (unmerged page sets or missing package)
 */
export async function drainLegacyMortgageArchive(o: {
  root: string;
  store: MortgageOptions["store"];
  entry: LegacyEntry;
  release: CliRelease;
  updates?: Config["updates"];
  clients?: Parameters<typeof setupMortgage>[5];
  limit?: number;
}): Promise<"ready" | "draining" | "blocked"> {
  const { entry, store, root } = o;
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
  const unbuilt: string[] = [];
  for (const doc of docs) {
    const s = progress.loans[doc.key];
    const hasZip = existsSync(join(work, "loans", doc.key, "transformed.zip"));
    const done =
      s &&
      (!progress.plan?.inputs || s.input === progress.plan.inputs[doc.key]) &&
      (s.error || hasZip);
    if (!done) unbuilt.push(doc.key);
  }
  if (!unbuilt.length) return "ready";

  if (!entry.config.publish) return "blocked";
  const pubCounty: PublishCounty = {
    ...entry.config,
    county: entry.name,
    publish: entry.config.publish,
  };
  let ready: Awaited<ReturnType<typeof setupMortgage>>;
  try {
    ready = await setupMortgage(
      pubCounty,
      store,
      join(root, "publish"),
      o.release,
      o.updates,
      o.clients,
    );
  } catch {
    return "blocked";
  }
  const releaseLock = await lock(ready.work);
  try {
    await planMortgage(ready.o);
    const built = await buildLoans(ready.o, o.limit ?? 10);
    return built.pending > 0 ? "draining" : "ready";
  } finally {
    await releaseLock();
  }
}

async function readCompletedListRows(
  root: string,
  entry: LegacyEntry,
): Promise<Set<string>> {
  const county = { ...entry.config, county: entry.name } as LegacyCounty;
  const { prepareRoot, work } = paths(root, county);
  const fetchedPath = join(prepareRoot, ".completed", "list-fetched.jsonl");
  const text = await readFile(fetchedPath, "utf8").catch(
    (e: NodeJS.ErrnoException) => {
      if (e.code === "ENOENT") return "";
      throw e;
    },
  );
  const rows = new Set(text.split("\n").filter(Boolean));
  if (!rows.size) return rows;

  // Exclude any row whose transform is recorded in failed.json so it will be
  // re-fetched and converted cleanly under Manifest v1.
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
      const name = `${runDir}-${String(i + 1).padStart(4, "0")}.zip`;
      if (failed.has(name)) rows.delete(lines[i]);
    }
  }
  return rows;
}

/**
 * Seeds `data/counties/<fips>.sqlite` from the drained legacy entries, writes
 * SharedPublisher adoption hints, verifies all inserted rows in a second pass,
 * and marks the county DB as migrated.
 *
 * All legacy directories remain untouched on disk as backup.
 */
export async function commitLegacyDbMigration(o: {
  root: string;
  candidate: LegacyMigrationCandidate;
  snapshots: Record<string, LegacySourceSnapshot>;
  now?: number;
}): Promise<{ migratedRows: number; migratedSources: number }> {
  const { root, candidate, snapshots } = o;
  const now = o.now ?? Date.now();
  const { canonical, plan, entries, sourceEntries } = candidate;
  const { fips } = canonical;

  // 1. Write SharedPublisher legacy adoption hints for every migrated group.
  for (const entry of entries) {
    const gKey = groupKey(entry.config.dataGroup);
    const hintPath = legacyAdoptionHintPath(root, fips, gKey);
    await mkdir(join(root, "publish-shared", fips, gKey), { recursive: true });
    const hint: LegacyAdoptionHint = {
      version: 1,
      kind: entry.config.prepare ? "prepare" : "mortgage",
      entryName: entry.name,
      owner: candidate.checkedCounty.owner,
      fips,
      groupKey: gKey,
    };
    await writeJson(hintPath, hint);
  }

  // 2. Gather per-source state before opening the DB transaction.
  const directRowsBySource = new Map<string, string[]>();
  const progressBySource = new Map<string, SourceProgress>();

  for (const [sourceId, planned] of Object.entries(plan.sources)) {
    const matched = sourceEntries[sourceId] ?? [];
    if (planned.mode === "direct") {
      // Only skip a CSV row if EVERY migrated group fed by this source already
      // fetched and validated it without failure.
      let common: Set<string> | undefined;
      for (const entry of matched) {
        const covered = await readCompletedListRows(root, entry);
        if (!common) common = covered;
        else {
          for (const row of common) if (!covered.has(row)) common.delete(row);
        }
      }
      const rows = [...(common ?? [])].sort();
      directRowsBySource.set(sourceId, rows);
      progressBySource.set(sourceId, {
        sourceId,
        mode: "direct",
        host: planned.host,
        configCommit: plan.configCommit,
      });
    } else if (planned.mode === "list") {
      const cursors: string[] = [];
      const lastRecents: string[] = [];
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
        } else {
          const hp = snap?.harvestProgress;
          const cursor = snap?.harvestCursor ?? hp?.cursor;
          if (cursor) {
            // If legacy DocumentLedger still had queued/delayed rows, step back
            // one day so the boundary day is re-checked and nothing is missed.
            const safeCursor =
              (snap?.ledgerQueued ?? 0) > 0 ? day(cursor, 1) : cursor;
            cursors.push(safeCursor);
          }
          if (hp?.lastRecent) lastRecents.push(hp.lastRecent);
          if (entry.config.backfill?.pass && !pass)
            pass = entry.config.backfill.pass;
        }
      }
      // Pick the most conservative (newest) cursor across merged entries so no
      // date is skipped for any group.
      const cursor = cursors.length ? cursors.sort().at(-1) : undefined;
      const lastRecent = lastRecents.length
        ? lastRecents.sort().at(0)
        : undefined;
      progressBySource.set(sourceId, {
        sourceId,
        mode: "list",
        host: planned.host,
        configCommit: plan.configCommit,
        ...(pass ? { pass } : {}),
        ...(cursor ? { cursor } : {}),
        ...(lastRecent ? { lastRecent } : {}),
        ...(recent ? { recent } : {}),
      });
    } else {
      progressBySource.set(sourceId, {
        sourceId,
        mode: "bulk",
        host: planned.host,
        configCommit: plan.configCommit,
      });
    }
  }

  // 3. Populate county SQLite DB atomically and verify before marking migratedAt.
  const db = openCountyDb(root, fips);
  try {
    const existingCounty = db.select().from(countyTable).get();
    if (existingCounty?.migratedAt) {
      return { migratedRows: 0, migratedSources: 0 };
    }

    let expectedRecords = 0;
    let expectedSteps = 0;
    db.transaction(
      (tx) => {
        tx.insert(countyTable)
          .values({
            fips,
            state: canonical.state,
            county: canonical.county,
            scriptCounty: canonical.scriptCounty,
            configCommit: plan.configCommit,
          })
          .onConflictDoUpdate({
            target: countyTable.fips,
            set: {
              state: canonical.state,
              county: canonical.county,
              scriptCounty: canonical.scriptCounty,
              configCommit: plan.configCommit,
            },
          })
          .run();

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

        for (const [sourceId, rows] of directRowsBySource) {
          if (!rows.length) continue;
          const consumers = sourceConsumersFromPlan(plan, sourceId);
          for (let i = 0; i < rows.length; i++) {
            const row = rows[i];
            const recordIndex = i + 1;
            const recordKey = sourceRecordKey({ sourceId, row });
            const archiveId = sourceArchiveKey({
              fips,
              configCommit: plan.configCommit,
              sourceId,
              runId: LEGACY_MIGRATED_RUN,
              recordIndex,
            });
            const location = sourceArtifactKey({
              fips,
              configCommit: plan.configCommit,
              sourceId,
              runId: LEGACY_MIGRATED_RUN,
              recordIndex,
            });
            tx.insert(records)
              .values({
                archiveId,
                kind: "source",
                configCommit: plan.configCommit,
                sourceId,
                runId: LEGACY_MIGRATED_RUN,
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
            expectedRecords++;

            for (const spec of consumers) {
              const isTransform = spec.kind === "transform";
              tx.insert(steps)
                .values({
                  archiveId,
                  configCommit: plan.configCommit,
                  consumerId: isTransform
                    ? `transform:${spec.datasetId}:${spec.transformId}`
                    : `assemble:${spec.datasetId}`,
                  kind: spec.kind,
                  datasetId: spec.datasetId,
                  transformId: isTransform ? spec.transformId : null,
                  publicationGroup: isTransform ? spec.publicationGroup : null,
                  assembler: isTransform ? null : spec.assembler,
                  status: isTransform ? "skipped" : "completed",
                  attempts: 0,
                  reason: isTransform ? LEGACY_ADOPTED_REASON : null,
                  updatedAt: now,
                  completedAt: now,
                })
                .onConflictDoNothing()
                .run();
              expectedSteps++;
            }
          }
        }
      },
      { behavior: "immediate" },
    );

    // Second-pass verification before marking migratedAt.
    const actualSources = await db.$count(
      sources,
      eq(sources.configCommit, plan.configCommit),
    );
    const actualRecords = await db.$count(
      records,
      and(
        eq(records.configCommit, plan.configCommit),
        eq(records.runId, LEGACY_MIGRATED_RUN),
      ),
    );
    const actualSteps = await db.$count(
      steps,
      eq(steps.configCommit, plan.configCommit),
    );
    if (
      actualSources !== progressBySource.size ||
      actualRecords !== expectedRecords ||
      actualSteps !== expectedSteps
    ) {
      throw Error(
        `Legacy migration verification failed for ${fips}: sources=${actualSources}/${progressBySource.size}, records=${actualRecords}/${expectedRecords}, steps=${actualSteps}/${expectedSteps}`,
      );
    }

    db.update(countyTable)
      .set({ migratedAt: now })
      .where(eq(countyTable.fips, fips))
      .run();

    return {
      migratedRows: actualRecords,
      migratedSources: actualSources,
    };
  } finally {
    db.$client.close();
  }
}
