import { createHash, randomUUID } from "node:crypto";
import {
  copyFile,
  lstat,
  mkdir,
  readFile,
  rename,
  rm,
  writeFile,
} from "node:fs/promises";
import { join } from "node:path";
import * as r from "@restatedev/restate-sdk";
import { inspectArtifactFile, type ArtifactStore } from "./artifact-store.ts";
import {
  buildGroupCar,
  listDir,
  uploadGroupArtifacts,
  type PublishState,
} from "./cli-publish.ts";
import {
  isSharedInputCounty,
  type Config,
  type SharedInputCountyConfig,
} from "./config.ts";
import {
  pinnedCli,
  planFingerprint,
  type CountyPlan,
  type PinnedCountyPlan,
} from "./county-plan.ts";
import { canonicalCounty, resolveCounty } from "./fips.ts";
import {
  assertArchiveRef,
  assertFips,
  clampPage,
  transformArtifactKey,
  transformOutputKey,
  type CanonicalCounty,
  type StorageArchiveRef,
} from "./input-state.ts";
import {
  Blocked,
  groupKey,
  lock,
  readJson,
  type AtlasClient,
  type CountyPage,
} from "./mortgage-publish.ts";
import {
  publicationHandoff,
  publicationHandoffKey,
  publicationSlotKey,
  type ValidatedOutputProducer,
  type ValidatedOutputRecord,
} from "./publication-handoff.ts";
import { atlasClient, type ResolveCli } from "./publish-run.ts";
import { due, type DueState } from "./publish-schedule.ts";

const INGEST_PAGE_SIZE = 50;
const MAX_INGEST_PAGES_PER_TURN = 4;
const MAX_BACKOFF_MS = 86400000;

export const sharedPublisherKey = publicationHandoffKey;

export type SharedPublishStage =
  | "idle"
  | "ingesting"
  | "building"
  | "published"
  | "dry-run"
  | "unchanged"
  | "empty"
  | "failed"
  | "blocked";

export type SharedPublishPending = {
  pr: string;
  cid: string;
  snapshotHash: string;
  configCommit?: string;
  slotCount: number;
  changedCount: number;
  proposedAt: number;
};

export type SharedPublishLast = {
  pr?: string;
  cid: string;
  snapshotHash: string;
  configCommit?: string;
  slotCount: number;
  publishedAt: number;
};

export type SharedPublisherCounts = {
  ingestedWorks: number;
  activeSlots: number;
  publishedSlots: number;
  pendingSlots: number;
  uploadedSlots: number;
  legacyRecords: number;
};

export type LegacyAdoptionSummary = {
  checked: boolean;
  adopted?: {
    sourceWorkDir: string;
    recordCount: number;
    adoptedAt: number;
  };
};

export type SharedPublisherStatus = DueState & {
  county?: CanonicalCounty;
  publicationGroup?: string;
  groupKey: string;
  stage: SharedPublishStage;
  reason?: "schedule" | "manual";
  activePin?: string;
  pinCursor: number;
  cliVersion?: string;
  error?: string;
  failingSince?: number;
  retryAttempt?: number;
  nextRetryAt?: number;
  counts: SharedPublisherCounts;
  pending?: SharedPublishPending;
  last?: SharedPublishLast;
  lastBuild?: { snapshotHash: string; cid: string; slots: number; at: number };
  legacyAdoption?: LegacyAdoptionSummary;
  updatedAt?: number;
};

export type SharedPublishNudgeInput = {
  expectedOwner?: string;
  expectedGeneration?: number;
  expectedConfigCommit?: string;
  fromFleet?: boolean;
};

export type SharedPublishCompletion = {
  pubKey: string;
  again?: boolean;
};

export type RetainedWorkRef = {
  slotId: string;
  workId: string;
  configCommit: string;
  archive: StorageArchiveRef;
  inputArchiveId: string;
  producer: ValidatedOutputProducer;
  recordKey: string;
  states: ("staged" | "pending" | "published")[];
};

export type RetainedWorksPage = {
  items: RetainedWorkRef[];
  nextOffset: number | null;
  total: number;
};

type InFlightIngest = {
  configCommit: string;
  targetOffset: number;
  reason: "schedule" | "manual";
  forceDryRun?: boolean;
};

type PublisherState = SharedPublisherStatus & {
  inFlightIngest?: InFlightIngest;
};

type CatalogWork = Omit<ValidatedOutputRecord, "owner" | "generation">;

type CatalogLegacyRecord = {
  name: string;
  sha256: string;
  bytes: number;
  copiedFile: string;
};

type CatalogPending = SharedPublishPending & {
  slots: Record<string, string>; // slotId -> workId
  legacyNames: string[];
};

// ponytail: single JSON catalog holds deduplicated works + slot->workId refs (~500 bytes/work);
// ceiling is ~500k active works per county/group before V8 string limits require a chunked/SQLite index.
type Catalog = {
  version: 1;
  fips: string;
  groupKey: string;
  activePin?: string;
  pinCursor: number;
  ingestedWorks: number;
  works: Record<string, CatalogWork>;
  stagedSlots: Record<string, string>; // slotId -> workId
  publishedSlots: Record<string, string>; // slotId -> workId
  legacyRecords: Record<string, CatalogLegacyRecord>;
  publishedLegacyNames: string[];
  legacyAdoption?: LegacyAdoptionSummary;
  pending?: CatalogPending;
  cids: string[];
  last?: SharedPublishLast;
};

type FencedAssignment = {
  entryName: string;
  county: CanonicalCounty;
  publicationGroup: string;
  groupKey: string;
  config: SharedInputCountyConfig;
  publish: NonNullable<SharedInputCountyConfig["publish"]>;
  fingerprint: string;
  plan: CountyPlan;
};

type StepFailure = {
  ok: false;
  kind: "aborted" | "blocked" | "failed";
  error: string;
};

class AssignmentAborted extends Error {}

const byKey = ([a]: [string, unknown], [b]: [string, unknown]) =>
  a < b ? -1 : a > b ? 1 : 0;

function classifyStepError(e: unknown): StepFailure {
  if (e instanceof AssignmentAborted)
    return { ok: false, kind: "aborted", error: e.message };
  if (e instanceof Blocked)
    return { ok: false, kind: "blocked", error: e.message };
  return {
    ok: false,
    kind: "failed",
    error: e instanceof Error ? e.message : String(e),
  };
}

function pendingSummary({
  slots: _slots,
  legacyNames: _legacyNames,
  ...summary
}: CatalogPending): SharedPublishPending {
  return summary;
}

function parseKey(key: string): { fips: string; groupKey: string } {
  const parts = key.split("~");
  if (parts.length !== 2 || !parts[1])
    throw new r.TerminalError("Invalid SharedPublisher key: " + key);
  assertFips(parts[0]);
  return { fips: parts[0], groupKey: parts[1] };
}

function emptyCatalog(fips: string, gKey: string): Catalog {
  return {
    version: 1,
    fips,
    groupKey: gKey,
    pinCursor: 0,
    ingestedWorks: 0,
    works: {},
    stagedSlots: {},
    publishedSlots: {},
    legacyRecords: {},
    publishedLegacyNames: [],
    cids: [],
  };
}

function emptyStatus(gKey: string): PublisherState {
  return {
    groupKey: gKey,
    stage: "idle",
    pinCursor: 0,
    counts: {
      ingestedWorks: 0,
      activeSlots: 0,
      publishedSlots: 0,
      pendingSlots: 0,
      uploadedSlots: 0,
      legacyRecords: 0,
    },
  };
}

function pruneWorks(catalog: Catalog) {
  const live = new Set<string>([
    ...Object.values(catalog.publishedSlots),
    ...Object.values(catalog.stagedSlots),
    ...Object.values(catalog.pending?.slots ?? {}),
  ]);
  for (const workId of Object.keys(catalog.works))
    if (!live.has(workId)) delete catalog.works[workId];
}

async function withCatalog<T>(
  work: string,
  fips: string,
  gKey: string,
  fn: (catalog: Catalog, save: () => Promise<void>) => Promise<T>,
): Promise<T> {
  const catalogPath = join(work, "catalog.json");
  const release = await lock(work);
  try {
    const catalog = await readJson<Catalog>(
      catalogPath,
      emptyCatalog(fips, gKey),
    );
    return await fn(catalog, async () => {
      pruneWorks(catalog);
      const tmp = `${catalogPath}.${randomUUID()}.tmp`;
      await writeFile(tmp, JSON.stringify(catalog));
      await rename(tmp, catalogPath);
    });
  } finally {
    await release();
  }
}

function computeSnapshotHash(
  slots: Record<string, string>,
  works: Record<string, CatalogWork>,
  legacyRecords: Record<string, CatalogLegacyRecord> = {},
): string {
  const hash = createHash("sha256");
  for (const [slotId, workId] of Object.entries(slots).sort(byKey)) {
    const entry = works[workId];
    if (!entry)
      throw new Blocked(`Missing catalog work ${workId} for ${slotId}`);
    hash.update(
      JSON.stringify([
        "slot",
        slotId,
        workId,
        entry.archive.sha256,
        entry.archive.bytes,
      ]) + "\n",
    );
  }
  for (const [name, rec] of Object.entries(legacyRecords).sort(byKey)) {
    hash.update(JSON.stringify(["legacy", name, rec.sha256, rec.bytes]) + "\n");
  }
  return hash.digest("hex");
}

function effectiveSlotsOf(catalog: Catalog): Record<string, string> {
  return { ...catalog.publishedSlots, ...catalog.stagedSlots };
}

function countChanged(
  effective: Record<string, string>,
  published: Record<string, string>,
  works: Record<string, CatalogWork>,
  legacyRecords: Record<string, CatalogLegacyRecord>,
  publishedLegacyNames: string[],
): number {
  let changed = 0;
  for (const [slotId, workId] of Object.entries(effective)) {
    const prevId = published[slotId];
    if (
      !prevId ||
      prevId !== workId ||
      works[prevId]?.archive.sha256 !== works[workId]?.archive.sha256
    )
      changed++;
  }
  const pubLegacy = new Set(publishedLegacyNames);
  for (const name of Object.keys(legacyRecords))
    if (!pubLegacy.has(name)) changed++;
  return changed;
}

async function readLegacyAtlasPages(
  legacyDir: string,
): Promise<{ state: string; county: string; fips: string }[]> {
  const pages: { state: string; county: string; fips: string }[] = [];
  const countiesDir = join(legacyDir, "out", "atlas", "counties");
  for (const st of await listDir(countiesDir)) {
    for (const file of await listDir(join(countiesDir, st))) {
      if (!file.endsWith(".json")) continue;
      const parsed = JSON.parse(
        await readFile(join(countiesDir, st, file), "utf8"),
      ) as Partial<CountyPage>;
      if (
        typeof parsed.state === "string" &&
        typeof parsed.county === "string" &&
        typeof parsed.fips === "string"
      )
        pages.push({
          state: parsed.state,
          county: parsed.county,
          fips: parsed.fips,
        });
    }
  }
  return pages;
}

async function inspectLegacyZip(filePath: string) {
  try {
    return await inspectArtifactFile(filePath, "legacy validated file");
  } catch (e) {
    throw new Blocked(e instanceof Error ? e.message : String(e));
  }
}

function workDirFor(root: string, fips: string, gKey: string): string {
  return join(root, "publish-shared", fips, gKey);
}

function ownerPayload(c: SharedInputCountyConfig) {
  return Buffer.from(
    JSON.stringify({ nodeId: c.owner, generation: c.generation }),
  );
}

function verifySlotBinding(
  entry: CatalogWork,
  expectedFips: string,
  expectedState: string,
  expectedCounty: string,
  expectedGroupKey: string,
) {
  if (
    entry.county.fips !== expectedFips ||
    entry.county.state !== expectedState ||
    entry.county.county !== expectedCounty ||
    groupKey(entry.publicationGroup) !== expectedGroupKey
  )
    throw new Blocked(
      `Canonical binding mismatch for slot ${entry.slotId}: expected ${expectedState}/${expectedCounty} (${expectedFips}) ${expectedGroupKey}`,
    );
  const artifactParams = {
    fips: entry.county.fips,
    configCommit: entry.configCommit,
    datasetId: entry.producer.datasetId,
    transformId: entry.producer.transformId,
    publicationGroup: entry.publicationGroup,
    inputArchiveId: entry.lineage.inputArchiveId,
  };
  if (entry.workId !== transformOutputKey(artifactParams))
    throw new Blocked(`Work ID mismatch for slot ${entry.slotId}`);
  const expectedSlotId = publicationSlotKey({
    fips: entry.county.fips,
    publicationGroup: entry.publicationGroup,
    datasetId: entry.producer.datasetId,
    transformId: entry.producer.transformId,
    recordKey: entry.lineage.recordKey,
  });
  if (entry.slotId !== expectedSlotId)
    throw new Blocked(`Slot ID mismatch for work ${entry.workId}`);
  assertArchiveRef(entry.archive, transformArtifactKey(artifactParams));
}

function isPlannedProducer(
  plan: CountyPlan,
  publicationGroup: string,
  producer: ValidatedOutputProducer,
): boolean {
  const transforms = plan.publications[publicationGroup];
  return (
    Boolean(transforms?.includes(producer.transformId)) &&
    plan.transforms[producer.transformId]?.dataset === producer.datasetId
  );
}

function publicStatus({
  inFlightIngest: _ignored,
  ...rest
}: PublisherState): SharedPublisherStatus {
  return rest;
}

function mergeCids(
  target: string[],
  incoming: readonly (string | undefined)[],
) {
  for (const cid of incoming)
    if (cid && !target.includes(cid)) target.push(cid);
}

export function sharedPublisher(deps: {
  root: string;
  nodeId: string;
  storage: Config["storage"];
  archive: { get(key: string): Promise<Buffer | null> };
  artifacts: ArtifactStore;
  load: () => Promise<Config>;
  resolve: ResolveCli;
  readPinnedPlan: (
    ctx: r.ObjectContext,
    countyName: string,
  ) => Promise<PinnedCountyPlan | null>;
  atlas?: AtlasClient;
  done?: (ctx: r.ObjectContext, result: SharedPublishCompletion) => void;
}) {
  const getAtlas = (dryRun: boolean) => deps.atlas ?? atlasClient(dryRun);

  async function resolveLiveConfig(
    fips: string,
    gKey: string,
  ): Promise<
    | { ok: true; match: Omit<FencedAssignment, "plan"> }
    | { ok: false; kind: "inactive" | "blocked"; reason: string }
  > {
    const cfg = await deps.load();
    if (
      cfg.nodeId !== deps.nodeId ||
      JSON.stringify(cfg.storage) !== JSON.stringify(deps.storage)
    )
      return {
        ok: false,
        kind: "inactive",
        reason: "Node identity or storage changed",
      };

    const sharedMatches: {
      entryName: string;
      c: SharedInputCountyConfig;
      canonical: CanonicalCounty;
      publicationGroup: string;
    }[] = [];
    const legacyConflicts: string[] = [];

    for (const [entryName, c] of Object.entries(cfg.counties)) {
      if (!c.enabled && !c.publish?.enabled) continue;
      if (isSharedInputCounty(c)) {
        let canonical;
        try {
          canonical = canonicalCounty(entryName, c);
        } catch {
          continue;
        }
        if (canonical.fips !== fips) continue;
        const matchedGroup = c.dataGroups.find((g) => groupKey(g) === gKey);
        if (!matchedGroup) continue;
        sharedMatches.push({
          entryName,
          c,
          canonical: { state: c.state, ...canonical },
          publicationGroup: matchedGroup,
        });
      } else {
        const resolved = resolveCounty(entryName, c);
        if (resolved.fips === fips && groupKey(c.dataGroup) === gKey)
          legacyConflicts.push(entryName);
      }
    }

    if (legacyConflicts.length && sharedMatches.length)
      return {
        ok: false,
        kind: "blocked",
        reason: `Ambiguous concurrent ownership for ${fips}/${gKey}: legacy county (${legacyConflicts.join(", ")}) conflicts with shared-input county (${sharedMatches.map((m) => m.entryName).join(", ")})`,
      };
    if (sharedMatches.length > 1)
      return {
        ok: false,
        kind: "blocked",
        reason: `Ambiguous concurrent ownership for ${fips}/${gKey}: multiple county entries (${sharedMatches.map((m) => m.entryName).join(", ")})`,
      };
    if (!sharedMatches.length)
      return { ok: false, kind: "inactive", reason: "County/group not active" };

    const [{ entryName, c, canonical, publicationGroup }] = sharedMatches;
    if (!c.enabled || !c.publish?.enabled)
      return {
        ok: false,
        kind: "inactive",
        reason: "Publishing is not enabled",
      };
    if (c.owner !== cfg.nodeId)
      return { ok: false, kind: "inactive", reason: "Owner mismatch" };
    const storedOwner = await deps.archive.get(
      "progress/owners/" + entryName + ".json",
    );
    if (!storedOwner?.equals(ownerPayload(c)))
      return {
        ok: false,
        kind: "inactive",
        reason: "Storage ownership marker mismatch",
      };
    return {
      ok: true,
      match: {
        entryName,
        county: canonical,
        publicationGroup,
        groupKey: gKey,
        config: c,
        publish: c.publish,
        fingerprint: planFingerprint(entryName, c),
      },
    };
  }

  async function fence(
    ctx: r.ObjectContext,
    fips: string,
    gKey: string,
    stepLabel: string,
    expectations?: {
      expectedOwner?: string;
      expectedGeneration?: number;
      expectedConfigCommit?: string;
    },
  ): Promise<
    | { ok: true; assignment: FencedAssignment }
    | { ok: false; kind: "inactive" | "blocked"; reason: string }
  > {
    const resolved = await ctx.run("fence-config:" + stepLabel, () =>
      resolveLiveConfig(fips, gKey),
    );
    if (!resolved.ok) return resolved;
    const { match } = resolved;
    if (
      (expectations?.expectedOwner &&
        match.config.owner !== expectations.expectedOwner) ||
      (expectations?.expectedGeneration !== undefined &&
        match.config.generation !== expectations.expectedGeneration)
    )
      return {
        ok: false,
        kind: "inactive",
        reason: "Stale owner or generation fence",
      };
    const pinned = await deps.readPinnedPlan(ctx, match.entryName);
    if (!pinned || pinned.fingerprint !== match.fingerprint)
      return {
        ok: false,
        kind: "inactive",
        reason: "Active plan missing or superseded",
      };
    const { plan } = pinned;
    if (
      plan.fips !== fips ||
      plan.state !== match.county.state ||
      plan.county !== match.county.county ||
      !Object.hasOwn(plan.publications, match.publicationGroup)
    )
      return {
        ok: false,
        kind: "blocked",
        reason: `Active plan does not bind ${match.county.state}/${match.county.county} (${fips}) ${match.publicationGroup}`,
      };
    if (
      expectations?.expectedConfigCommit &&
      plan.configCommit !== expectations.expectedConfigCommit
    )
      return {
        ok: false,
        kind: "inactive",
        reason: "Stale config commit fence",
      };
    return { ok: true, assignment: { ...match, plan } };
  }

  async function verifyBeforeSideEffect(
    assignment: FencedAssignment,
    requireLive: boolean,
  ): Promise<void> {
    const resolved = await resolveLiveConfig(
      assignment.county.fips,
      assignment.groupKey,
    );
    if (!resolved.ok) {
      if (resolved.kind === "blocked") throw new Blocked(resolved.reason);
      throw new AssignmentAborted(resolved.reason);
    }
    const live = resolved.match;
    if (
      live.entryName !== assignment.entryName ||
      live.config.owner !== assignment.config.owner ||
      live.config.generation !== assignment.config.generation ||
      live.fingerprint !== assignment.fingerprint ||
      live.publish.atlasRepo !== assignment.publish.atlasRepo ||
      (requireLive && live.publish.dryRun)
    )
      throw new AssignmentAborted("Assignment or publish settings changed");
  }

  function recordFailure(
    ctx: r.ObjectContext,
    s: PublisherState,
    assignment: FencedAssignment,
    failure: StepFailure,
    at: number,
    options?: { updateAttempt?: boolean; scheduleRetry?: boolean },
  ): { status: SharedPublisherStatus; again: boolean } {
    if (failure.kind === "aborted") {
      s.stage = "idle";
      s.updatedAt = at;
      ctx.set("status", s);
      return { status: publicStatus(s), again: false };
    }
    s.stage = failure.kind;
    s.error = failure.error.slice(0, 500);
    s.failingSince ??= at;
    if (options?.updateAttempt) s.lastAttempt = at;
    s.updatedAt = at;
    if (failure.kind === "failed" && options?.scheduleRetry) {
      s.retryAttempt = (s.retryAttempt ?? 0) + 1;
      const delayMs = Math.min(
        MAX_BACKOFF_MS,
        assignment.config.retryMs * 2 ** (s.retryAttempt - 1),
      );
      s.nextRetryAt = at + delayMs;
      ctx.objectSendClient(self, ctx.key).nudge(
        {
          expectedOwner: assignment.config.owner,
          expectedGeneration: assignment.config.generation,
          expectedConfigCommit: assignment.plan.configCommit,
        },
        r.rpc.sendOpts({ delay: delayMs }),
      );
    }
    ctx.set("status", s);
    return { status: publicStatus(s), again: false };
  }

  function succeed(
    ctx: r.ObjectContext,
    s: PublisherState,
    stage: SharedPublishStage,
    at: number,
  ) {
    s.stage = stage;
    s.lastAttempt = at;
    delete s.failingSince;
    delete s.retryAttempt;
    delete s.nextRetryAt;
    s.updatedAt = at;
    ctx.set("status", s);
    return { status: publicStatus(s), again: false };
  }

  async function execute(
    ctx: r.ObjectContext,
    input: SharedPublishNudgeInput,
    manual?: { forceDryRun?: boolean },
  ): Promise<{ status: SharedPublisherStatus; again: boolean }> {
    const { fips, groupKey: gKey } = parseKey(ctx.key);
    const s = (await ctx.get<PublisherState>("status")) ?? emptyStatus(gKey);
    const now = await ctx.date.now();
    const step = <T extends { ok: true }>(name: string, fn: () => Promise<T>) =>
      ctx.run<T | StepFailure>(name, () => fn().catch(classifyStepError));

    const fenced = await fence(ctx, fips, gKey, "start", {
      expectedOwner: input.expectedOwner,
      expectedGeneration: input.expectedGeneration,
      expectedConfigCommit: input.expectedConfigCommit,
    });
    if (!fenced.ok) {
      if (fenced.kind === "blocked") {
        s.stage = "blocked";
        s.error = fenced.reason.slice(0, 500);
        s.failingSince ??= now;
        s.updatedAt = now;
        ctx.set("status", s);
      }
      return { status: publicStatus(s), again: false };
    }
    const assignment = fenced.assignment;
    const { plan, county, publicationGroup, publish } = assignment;
    const work = workDirFor(deps.root, fips, gKey);

    s.county = county;
    s.publicationGroup = publicationGroup;
    s.armedAt ??= now;
    s.updatedAt = now;

    // Step 0: One-time safe legacy adoption from publish-runs/<config name>/<groupKey>.
    if (!s.legacyAdoption?.checked) {
      const adoption = await step("adopt-legacy", async () => {
        const cfg = await deps.load();
        const publishRunsRoot = join(deps.root, "publish-runs");
        const candidates: {
          dirName: string;
          legacyDir: string;
          atlasMatches: boolean;
        }[] = [];

        for (const dirName of (await listDir(publishRunsRoot)).sort()) {
          const legacyDir = join(publishRunsRoot, dirName, gKey);
          const hasState = await lstat(join(legacyDir, "state.json"))
            .then((st) => st.isFile())
            .catch(() => false);
          const validatedFiles = (
            await listDir(join(legacyDir, "validated"))
          ).filter((f) => f.endsWith(".zip"));
          if (!hasState && !validatedFiles.length) continue;

          const atlasPages = await readLegacyAtlasPages(legacyDir);
          const conflictingPage = atlasPages.find(
            (p) =>
              p.fips !== county.fips ||
              p.state !== county.state ||
              p.county !== county.county,
          );
          if (conflictingPage) {
            if (dirName === assignment.entryName)
              throw new Blocked(
                `Legacy directory publish-runs/${dirName}/${gKey} has Atlas county mismatch (${conflictingPage.state}/${conflictingPage.county} ${conflictingPage.fips} vs expected ${county.state}/${county.county} ${county.fips})`,
              );
            continue;
          }
          const atlasMatches = atlasPages.some(
            (p) =>
              p.fips === county.fips &&
              p.state === county.state &&
              p.county === county.county,
          );

          const configuredOther =
            dirName !== assignment.entryName
              ? cfg.counties[dirName]
              : undefined;
          if (configuredOther) {
            const otherFips = isSharedInputCounty(configuredOther)
              ? (() => {
                  try {
                    return canonicalCounty(dirName, configuredOther).fips;
                  } catch {
                    return undefined;
                  }
                })()
              : resolveCounty(dirName, configuredOther).fips;
            if (otherFips && otherFips !== county.fips) continue;
          }

          const matchesByName =
            dirName === assignment.entryName ||
            resolveCounty(dirName, { state: county.state }).fips ===
              county.fips;
          if (matchesByName || atlasMatches)
            candidates.push({ dirName, legacyDir, atlasMatches });
        }

        if (candidates.length > 1)
          throw new Blocked(
            `Ambiguous legacy publish-runs directories for ${county.state}/${county.county} (${county.fips}) ${gKey}: ${candidates.map((c) => `publish-runs/${c.dirName}/${gKey}`).join(", ")}; resolve duplicates before adopting`,
          );

        return withCatalog(work, fips, gKey, async (catalog, save) => {
          const summary = () => ({
            ok: true as const,
            adoption: catalog.legacyAdoption!,
            legacyCount: Object.keys(catalog.legacyRecords).length,
            last: catalog.last,
            pending: catalog.pending
              ? pendingSummary(catalog.pending)
              : undefined,
          });
          if (catalog.legacyAdoption?.checked) return summary();
          if (!candidates.length) {
            catalog.legacyAdoption = { checked: true };
            await save();
            return summary();
          }

          const [{ dirName, legacyDir, atlasMatches }] = candidates;
          if (dirName !== assignment.entryName) {
            const legacyOwnerBuf = await deps.archive.get(
              "progress/owners/" + dirName + ".json",
            );
            let legacyOwnerMismatch = false;
            if (legacyOwnerBuf) {
              try {
                const parsed = JSON.parse(legacyOwnerBuf.toString()) as {
                  nodeId?: string;
                };
                if (parsed.nodeId && parsed.nodeId !== assignment.config.owner)
                  legacyOwnerMismatch = true;
              } catch {
                legacyOwnerMismatch = true;
              }
            }
            if (!atlasMatches || legacyOwnerMismatch)
              throw new Blocked(
                `Found legacy directory publish-runs/${dirName}/${gKey} that may belong to ${county.state}/${county.county} (${county.fips}), but cannot verify unambiguous ownership for config entry ${assignment.entryName}; rename or clean up the legacy directory before adopting`,
              );
          }

          const stateFile = join(legacyDir, "state.json");
          let legacyState: PublishState = { cids: [] };
          try {
            const st = await lstat(stateFile).catch(() => null);
            if (st && !st.isFile()) throw Error("not a regular file");
            const parsed = await readJson<PublishState>(stateFile, {
              cids: [],
            });
            if (!parsed || typeof parsed !== "object")
              throw Error("not an object");
            legacyState = {
              ...parsed,
              cids: Array.isArray(parsed.cids) ? parsed.cids : [],
            };
          } catch (e) {
            throw new Blocked(
              `Unreadable legacy state.json at ${stateFile}: ${String(e)}`,
            );
          }

          const validatedDir = join(legacyDir, "validated");
          const validatedNames = (await listDir(validatedDir))
            .filter((f) => f.endsWith(".zip"))
            .sort();
          const validatedSet = new Set(validatedNames);

          for (const name of [
            ...(legacyState.published ?? []),
            ...(legacyState.pending?.names ?? []),
          ]) {
            if (!validatedSet.has(name))
              throw new Blocked(
                `Missing referenced validated file ${name} in publish-runs/${dirName}/${gKey}/validated; restore it before adopting`,
              );
          }

          const destDir = join(work, "legacy-validated");
          await mkdir(destDir, { recursive: true });
          const legacyRecords: Record<string, CatalogLegacyRecord> = {};
          for (let i = 0; i < validatedNames.length; i++) {
            const name = validatedNames[i];
            const srcPath = join(validatedDir, name);
            const { sha256: fileSha, bytes } = await inspectLegacyZip(srcPath);
            const copiedFile = `l-${String(i).padStart(6, "0")}-${fileSha.slice(0, 16)}.zip`;
            await copyFile(srcPath, join(destDir, copiedFile));
            legacyRecords[name] = { name, sha256: fileSha, bytes, copiedFile };
          }

          catalog.legacyRecords = legacyRecords;
          catalog.publishedLegacyNames = [
            ...new Set(legacyState.published ?? []),
          ].sort();
          mergeCids(catalog.cids, [
            ...legacyState.cids,
            legacyState.last?.cid,
            legacyState.pending?.cid,
          ]);

          if (legacyState.last?.cid) {
            const publishedSubset = Object.fromEntries(
              catalog.publishedLegacyNames.map((n) => [n, legacyRecords[n]]),
            );
            catalog.last = {
              pr: legacyState.last.pr,
              cid: legacyState.last.cid,
              snapshotHash: computeSnapshotHash({}, {}, publishedSubset),
              slotCount: catalog.publishedLegacyNames.length,
              publishedAt: now,
            };
          }

          if (legacyState.pending) {
            const pendingLegacyNames = [
              ...new Set([
                ...catalog.publishedLegacyNames,
                ...legacyState.pending.names,
              ]),
            ].sort();
            const pendingSubset = Object.fromEntries(
              pendingLegacyNames.map((n) => [n, legacyRecords[n]]),
            );
            catalog.pending = {
              pr: legacyState.pending.pr,
              cid: legacyState.pending.cid,
              snapshotHash: computeSnapshotHash({}, {}, pendingSubset),
              slotCount: pendingLegacyNames.length,
              changedCount: legacyState.pending.names.length,
              proposedAt: now,
              slots: {},
              legacyNames: pendingLegacyNames,
            };
          }

          catalog.legacyAdoption = {
            checked: true,
            adopted: {
              sourceWorkDir: legacyDir,
              recordCount: validatedNames.length,
              adoptedAt: now,
            },
          };
          await save();
          return summary();
        });
      });
      if (!adoption.ok) return recordFailure(ctx, s, assignment, adoption, now);
      s.legacyAdoption = adoption.adoption;
      s.counts.legacyRecords = adoption.legacyCount;
      if (adoption.last) s.last = adoption.last;
      if (adoption.pending) {
        s.pending = adoption.pending;
        s.counts.pendingSlots = adoption.pending.slotCount;
      }
      ctx.set("status", s);
    }

    if (s.inFlightIngest && s.inFlightIngest.configCommit !== plan.configCommit)
      delete s.inFlightIngest;
    const isRetryDue =
      s.stage === "failed" &&
      s.nextRetryAt !== undefined &&
      now >= s.nextRetryAt;
    const reason: "schedule" | "manual" | null = manual
      ? "manual"
      : s.inFlightIngest
        ? s.inFlightIngest.reason
        : isRetryDue
          ? (s.reason ?? "schedule")
          : due(publish, s, now)
            ? "schedule"
            : null;

    if (!reason) {
      if (s.stage === "blocked") {
        s.stage = "idle";
        delete s.error;
        delete s.failingSince;
      }
      ctx.set("status", s);
      return { status: publicStatus(s), again: false };
    }

    const forceDryRun = Boolean(
      manual?.forceDryRun || s.inFlightIngest?.forceDryRun,
    );
    const effectiveDryRun = forceDryRun || publish.dryRun;

    // Step 1: Check pending PR status only when a publish pass is due (avoid idle GitHub polling).
    if (s.pending && !effectiveDryRun) {
      const prCheck = await step("check-pending-pr", async () => {
        const atlas = getAtlas(false);
        if (!atlas.status)
          throw new Blocked(
            "Checking a pull request needs a GitHub Atlas client",
          );
        const prStatus = await atlas.status(publish.atlasRepo, s.pending!.pr);
        if (prStatus === "open")
          return { ok: true as const, outcome: "open" as const };
        return withCatalog(work, fips, gKey, async (catalog, save) => {
          if (prStatus === "closed") {
            delete catalog.pending;
            await save();
            return { ok: true as const, outcome: "closed" as const };
          }
          const mergedPending = catalog.pending;
          if (mergedPending) {
            catalog.publishedSlots = { ...mergedPending.slots };
            catalog.publishedLegacyNames = [...mergedPending.legacyNames];
            mergeCids(catalog.cids, [mergedPending.cid]);
            catalog.last = {
              pr: mergedPending.pr,
              cid: mergedPending.cid,
              snapshotHash: mergedPending.snapshotHash,
              configCommit: mergedPending.configCommit,
              slotCount:
                Object.keys(mergedPending.slots).length +
                catalog.publishedLegacyNames.length,
              publishedAt: now,
            };
            delete catalog.pending;
            await save();
            return {
              ok: true as const,
              outcome: "merged" as const,
              last: catalog.last,
              publishedSlots: Object.keys(catalog.publishedSlots).length,
            };
          }
          return { ok: true as const, outcome: "merged" as const };
        });
      });
      if (!prCheck.ok)
        return recordFailure(ctx, s, assignment, prCheck, now, {
          updateAttempt: true,
          scheduleRetry: true,
        });
      if (prCheck.outcome === "closed") {
        delete s.pending;
        s.counts.pendingSlots = 0;
      } else if (prCheck.outcome === "merged") {
        delete s.pending;
        s.counts.pendingSlots = 0;
        if (prCheck.last) {
          s.last = prCheck.last;
          s.counts.publishedSlots =
            prCheck.publishedSlots ?? s.counts.publishedSlots;
        }
      }
      ctx.set("status", s);
    }

    // Switch active pin in one place: resets stagedSlots + pinCursor so rollbacks A->B->A re-ingest cleanly.
    if (s.activePin !== plan.configCommit) {
      const switched = await step("switch-pin", () =>
        withCatalog(work, fips, gKey, async (catalog, save) => {
          if (catalog.activePin !== plan.configCommit) {
            catalog.activePin = plan.configCommit;
            catalog.pinCursor = 0;
            catalog.stagedSlots = {};
            await save();
          }
          return {
            ok: true as const,
            pinCursor: catalog.pinCursor,
            ingestedWorks: catalog.ingestedWorks,
            activeSlots: Object.keys(effectiveSlotsOf(catalog)).length,
          };
        }),
      );
      if (!switched.ok)
        return recordFailure(ctx, s, assignment, switched, now, {
          updateAttempt: true,
          scheduleRetry: true,
        });
      s.activePin = plan.configCommit;
      s.pinCursor = switched.pinCursor;
      s.counts.ingestedWorks = switched.ingestedWorks;
      s.counts.activeSlots = switched.activeSlots;
      delete s.retryAttempt;
      delete s.nextRetryAt;
    }
    s.reason = reason;
    delete s.error;
    ctx.set("status", s);

    // Step 2: Bounded paged ingestion from PublicationHandoff.listOutputs for active pin only.
    let cursor = s.pinCursor;
    let targetOffset = s.inFlightIngest?.targetOffset;
    let pagesRead = 0;
    while (pagesRead < MAX_INGEST_PAGES_PER_TURN) {
      if (targetOffset !== undefined && cursor >= targetOffset) break;
      const limit =
        targetOffset !== undefined
          ? Math.min(INGEST_PAGE_SIZE, targetOffset - cursor)
          : INGEST_PAGE_SIZE;
      const page = await ctx
        .objectClient(publicationHandoff, ctx.key)
        .listOutputs({
          configCommit: plan.configCommit,
          offset: cursor,
          limit,
        });
      if (targetOffset === undefined) {
        targetOffset = page.total;
        s.inFlightIngest = {
          configCommit: plan.configCommit,
          targetOffset,
          reason,
          ...(forceDryRun ? { forceDryRun: true } : {}),
        };
      }
      if (!page.items.length) {
        cursor = Math.max(cursor, targetOffset);
        break;
      }
      const pageOffset = cursor;
      const ingested = await step("ingest-page:" + pageOffset, () =>
        withCatalog(work, fips, gKey, async (catalog, save) => {
          const already = catalog.pinCursor;
          for (let i = 0; i < page.items.length; i++) {
            const idx = pageOffset + i;
            if (idx < already) continue;
            const rec = page.items[i];
            if (rec.configCommit !== plan.configCommit)
              throw new Blocked(
                `Handoff commit mismatch: expected ${plan.configCommit}, got ${rec.configCommit}`,
              );
            const { owner: _o, generation: _g, ...slot } = rec;
            verifySlotBinding(slot, fips, county.state, county.county, gKey);
            if (isPlannedProducer(plan, publicationGroup, rec.producer)) {
              catalog.works[slot.workId] = slot;
              catalog.stagedSlots[slot.slotId] = slot.workId;
              catalog.ingestedWorks++;
            }
          }
          const nextCursor = Math.max(already, pageOffset + page.items.length);
          catalog.pinCursor = nextCursor;
          await save();
          return {
            ok: true as const,
            nextCursor,
            ingestedWorks: catalog.ingestedWorks,
            activeSlots: Object.keys(effectiveSlotsOf(catalog)).length,
          };
        }),
      );
      if (!ingested.ok)
        return recordFailure(ctx, s, assignment, ingested, now, {
          updateAttempt: true,
        });
      cursor = ingested.nextCursor;
      s.pinCursor = cursor;
      s.counts.ingestedWorks = ingested.ingestedWorks;
      s.counts.activeSlots = ingested.activeSlots;
      pagesRead++;
      if (page.nextOffset === null || cursor >= targetOffset) break;
    }

    if (targetOffset !== undefined && cursor < targetOffset) {
      s.stage = "ingesting";
      s.updatedAt = await ctx.date.now();
      ctx.set("status", s);
      return { status: publicStatus(s), again: true };
    }

    delete s.inFlightIngest;
    s.stage = "building";
    ctx.set("status", s);

    // Step 3: Materialize frozen snapshot, run hash -> validate -> export-tables.
    const buildStep = await step("build-snapshot", async () => {
      await verifyBeforeSideEffect(assignment, !effectiveDryRun);
      const atlas = getAtlas(effectiveDryRun);
      return withCatalog(work, fips, gKey, async (catalog, save) => {
        const effective = effectiveSlotsOf(catalog);
        const slotEntries = Object.entries(effective);
        const legacyEntries = Object.entries(catalog.legacyRecords);
        const totalRecords = slotEntries.length + legacyEntries.length;
        if (!totalRecords)
          return { ok: true as const, action: "empty" as const, records: 0 };

        const snapshotHash = computeSnapshotHash(
          effective,
          catalog.works,
          catalog.legacyRecords,
        );
        const changedCount = countChanged(
          effective,
          catalog.publishedSlots,
          catalog.works,
          catalog.legacyRecords,
          catalog.publishedLegacyNames,
        );

        if (!effectiveDryRun && catalog.pending?.snapshotHash === snapshotHash)
          return {
            ok: true as const,
            action: "unchanged" as const,
            records: totalRecords,
            snapshotHash,
            cid: catalog.pending.cid,
            pr: catalog.pending.pr,
          };
        if (!changedCount && catalog.last?.snapshotHash === snapshotHash)
          return {
            ok: true as const,
            action: "unchanged" as const,
            records: totalRecords,
            snapshotHash,
            cid: catalog.last.cid,
            pr: catalog.last.pr,
          };
        if (effectiveDryRun && s.lastBuild?.snapshotHash === snapshotHash)
          return {
            ok: true as const,
            action: "unchanged" as const,
            records: totalRecords,
            snapshotHash,
            cid: s.lastBuild.cid,
          };

        const atlasPath = `counties/${county.state}/${county.county}.json`;
        const page = await atlas.page(publish.atlasRepo, atlasPath);
        const publishedCid = page?.groups?.[gKey]?.cid;
        const knownCids = new Set<string>([
          ...catalog.cids,
          ...(catalog.last?.cid ? [catalog.last.cid] : []),
          ...(catalog.pending?.cid ? [catalog.pending.cid] : []),
        ]);
        const foreign =
          publishedCid && !knownCids.has(publishedCid) ? publishedCid : null;
        if (foreign && !publish.allowReplace && !effectiveDryRun)
          throw new Blocked(
            `${county.state}/${county.county} already publishes a ${gKey} group (${publishedCid}) this node did not publish; set publish.allowReplace after deciding how its records carry over`,
          );

        const out = join(work, "out");
        const groupDir = join(work, "group");
        await rm(out, { recursive: true, force: true });
        await rm(groupDir, { recursive: true, force: true });
        await mkdir(out, { recursive: true });
        await mkdir(groupDir, { recursive: true });

        for (const [slotId, workId] of slotEntries) {
          const entry = catalog.works[workId];
          if (!entry)
            throw new Blocked(`Missing catalog work ${workId} for ${slotId}`);
          verifySlotBinding(entry, fips, county.state, county.county, gKey);
          await deps.artifacts.materialize(
            entry.archive,
            join(groupDir, `${slotId}.zip`),
          );
        }

        for (const [, rec] of legacyEntries) {
          const legacySrc = join(work, "legacy-validated", rec.copiedFile);
          const actual = await inspectLegacyZip(legacySrc);
          if (actual.sha256 !== rec.sha256 || actual.bytes !== rec.bytes)
            throw new Blocked(
              `Adopted legacy archive corrupted: ${rec.name} (${rec.copiedFile})`,
            );
          await copyFile(legacySrc, join(groupDir, rec.copiedFile));
        }

        const { cli, version } = await deps.resolve();
        const pinned = pinnedCli(cli, plan.configCommit);
        const { car, tablesDir, updated, entry } = await buildGroupCar({
          cli: pinned,
          groupDir,
          outDir: out,
          state: county.state,
          county: county.county,
          fips: county.fips,
          groupKey: gKey,
          page,
        });

        const producers = [...(plan.publications[publicationGroup] ?? [])]
          .sort()
          .map((tid) => `${plan.transforms[tid]?.dataset}/${tid}`)
          .join(", ");
        const title = `${county.state}/${county.county}: ${gKey} group, ${totalRecords} records`;
        const body = [
          `${publicationGroup} group for ${county.county}, ${county.state} (FIPS ${county.fips}), published by the mining node from shared-input outputs.`,
          "",
          "| | |",
          "| --- | --- |",
          `| groups.${gKey} cid | \`${entry.cid}\` |`,
          `| tables | \`${entry.tables}\` |`,
          `| schema | \`${entry.schema}\` |`,
          `| records | ${totalRecords} (${changedCount} added or updated) |`,
          `| previous cid | ${catalog.last ? "`" + catalog.last.cid + "`" : "none"} |`,
          ...(foreign
            ? [
                `| replaces | \`${foreign}\`, a ${gKey} group this node did not publish |`,
              ]
            : []),
          `| config commit | \`${plan.configCommit}\` |`,
          `| producers | \`${producers}\` |`,
          `| elephant-cli | ${version} |`,
          "",
          "Every record passed `elephant-cli transform` and `elephant-cli validate`. The county CAR also passed validation.",
          ...(effectiveDryRun
            ? ["", "**Dry run**: nothing was uploaded; do not merge."]
            : []),
        ].join("\n");
        await writeFile(join(out, "pr.md"), `# ${title}\n\n${body}\n`);

        if (effectiveDryRun)
          return {
            ok: true as const,
            action: "dry-run" as const,
            records: totalRecords,
            snapshotHash,
            cid: entry.cid,
            cliVersion: version,
          };

        const allLegacyNames = legacyEntries.map(([name]) => name).sort();
        if (catalog.pending?.cid === entry.cid) {
          catalog.pending.snapshotHash = snapshotHash;
          catalog.pending.slots = effective;
          catalog.pending.legacyNames = allLegacyNames;
          catalog.pending.slotCount = totalRecords;
          catalog.pending.changedCount = changedCount;
          await save();
          return {
            ok: true as const,
            action: "unchanged" as const,
            records: totalRecords,
            snapshotHash,
            cid: entry.cid,
            pr: catalog.pending.pr,
            cliVersion: version,
          };
        }

        if (
          !catalog.pending &&
          !foreign &&
          (publishedCid === entry.cid || catalog.last?.cid === entry.cid)
        ) {
          const pr =
            catalog.last?.cid === entry.cid ? catalog.last.pr : undefined;
          catalog.publishedSlots = effective;
          catalog.publishedLegacyNames = allLegacyNames;
          mergeCids(catalog.cids, [entry.cid]);
          catalog.last = {
            pr,
            cid: entry.cid,
            snapshotHash,
            configCommit: plan.configCommit,
            slotCount: totalRecords,
            publishedAt: now,
          };
          await save();
          return {
            ok: true as const,
            action: "recovered-published" as const,
            records: totalRecords,
            publishedSlots: slotEntries.length,
            snapshotHash,
            cid: entry.cid,
            pr,
            last: catalog.last,
            cliVersion: version,
          };
        }

        return {
          ok: true as const,
          action: "ready-to-upload" as const,
          records: totalRecords,
          changedCount,
          snapshotHash,
          cid: entry.cid,
          car,
          tablesDir,
          atlasPath,
          updatedContent: JSON.stringify(updated, null, 2) + "\n",
          title,
          body,
          cliVersion: version,
        };
      });
    });

    const at = await ctx.date.now();
    if (!buildStep.ok)
      return recordFailure(ctx, s, assignment, buildStep, at, {
        updateAttempt: true,
        scheduleRetry: true,
      });

    if ("cliVersion" in buildStep && buildStep.cliVersion)
      s.cliVersion = buildStep.cliVersion;

    if (buildStep.action !== "ready-to-upload") {
      if (buildStep.action !== "empty" && "cid" in buildStep && buildStep.cid) {
        s.lastBuild = {
          snapshotHash: buildStep.snapshotHash,
          cid: buildStep.cid,
          slots: buildStep.records,
          at,
        };
      }
      if (buildStep.action === "recovered-published") {
        s.last = buildStep.last;
        s.counts.publishedSlots = buildStep.publishedSlots;
        return succeed(ctx, s, "unchanged", at);
      }
      return succeed(ctx, s, buildStep.action, at);
    }

    const refenceLive = async (label: string) => {
      const check = await fence(ctx, fips, gKey, label, {
        expectedOwner: assignment.config.owner,
        expectedGeneration: assignment.config.generation,
        expectedConfigCommit: plan.configCommit,
      });
      if (!check.ok || check.assignment.publish.dryRun) {
        const failure: StepFailure =
          !check.ok && check.kind === "blocked"
            ? { ok: false, kind: "blocked", error: check.reason }
            : { ok: false, kind: "aborted", error: "Assignment changed" };
        return recordFailure(ctx, s, assignment, failure, await ctx.date.now());
      }
      return null;
    };

    const abortedPreUpload = await refenceLive("pre-upload");
    if (abortedPreUpload) return abortedPreUpload;

    // Step 5: Upload CAR + tables and persist CID history before proposal.
    const uploadStep = await step("upload-artifacts", () =>
      withCatalog(work, fips, gKey, async (catalog, save) => {
        const { cli } = await deps.resolve();
        await uploadGroupArtifacts({
          cli: pinnedCli(cli, plan.configCommit),
          car: buildStep.car,
          tablesDir: buildStep.tablesDir,
          outDir: join(work, "out"),
          beforeUpload: () => verifyBeforeSideEffect(assignment, true),
        });
        mergeCids(catalog.cids, [buildStep.cid]);
        await save();
        return { ok: true as const };
      }),
    );

    if (!uploadStep.ok)
      return recordFailure(
        ctx,
        s,
        assignment,
        uploadStep,
        await ctx.date.now(),
        { updateAttempt: true, scheduleRetry: true },
      );

    s.counts.uploadedSlots = buildStep.records;
    ctx.set("status", s);

    // Step 6: Re-fence before Atlas PR proposal.
    const abortedPrePropose = await refenceLive("pre-propose");
    if (abortedPrePropose) return abortedPrePropose;

    const proposeStep = await step("propose-pr", async () => {
      await verifyBeforeSideEffect(assignment, true);
      const atlas = getAtlas(false);
      if (!atlas.propose)
        throw new Blocked("Publishing needs a GitHub Atlas client");
      const pr = await atlas.propose({
        repo: publish.atlasRepo,
        branch: `mining-node/${gKey}-${county.state.toLowerCase()}-${county.county}`,
        path: buildStep.atlasPath,
        content: buildStep.updatedContent,
        title: buildStep.title,
        body: buildStep.body,
      });
      return withCatalog(work, fips, gKey, async (catalog, save) => {
        catalog.pending = {
          pr,
          cid: buildStep.cid,
          snapshotHash: buildStep.snapshotHash,
          configCommit: plan.configCommit,
          slotCount: buildStep.records,
          changedCount: buildStep.changedCount,
          proposedAt: now,
          slots: effectiveSlotsOf(catalog),
          legacyNames: Object.keys(catalog.legacyRecords).sort(),
        };
        mergeCids(catalog.cids, [buildStep.cid]);
        await save();
        return { ok: true as const, pending: pendingSummary(catalog.pending) };
      });
    });

    const doneAt = await ctx.date.now();
    if (!proposeStep.ok)
      return recordFailure(ctx, s, assignment, proposeStep, doneAt, {
        updateAttempt: true,
        scheduleRetry: true,
      });

    s.lastBuild = {
      snapshotHash: buildStep.snapshotHash,
      cid: buildStep.cid,
      slots: buildStep.records,
      at: doneAt,
    };
    s.pending = { ...proposeStep.pending, proposedAt: doneAt };
    s.counts.pendingSlots = buildStep.records;
    return succeed(ctx, s, "published", doneAt);
  }

  const self = r.object({
    name: "SharedPublisher",
    options: {
      inactivityTimeout: { minutes: 30 },
      abortTimeout: { hours: 2 },
    },
    handlers: {
      status: r.handlers.object.shared(
        async (
          ctx: r.ObjectSharedContext,
        ): Promise<SharedPublisherStatus | null> => {
          const s = await ctx.get<PublisherState>("status");
          return s ? publicStatus(s) : null;
        },
      ),
      listRetainedWorks: r.handlers.object.shared(
        async (
          ctx: r.ObjectSharedContext,
          input?: { offset?: number; limit?: number },
        ): Promise<RetainedWorksPage> => {
          const { fips, groupKey: gKey } = parseKey(ctx.key);
          const work = workDirFor(deps.root, fips, gKey);
          const { start, count } = clampPage(input?.offset, input?.limit);
          return ctx.run("list-retained-works", async () => {
            const catalog = await readJson<Catalog>(
              join(work, "catalog.json"),
              emptyCatalog(fips, gKey),
            );
            const statesByWork = new Map<
              string,
              ("staged" | "pending" | "published")[]
            >();
            const mark = (
              slots: Record<string, string> | undefined,
              state: "staged" | "pending" | "published",
            ) => {
              for (const workId of Object.values(slots ?? {})) {
                const list = statesByWork.get(workId) ?? [];
                if (!list.includes(state)) list.push(state);
                statesByWork.set(workId, list);
              }
            };
            mark(catalog.publishedSlots, "published");
            mark(catalog.pending?.slots, "pending");
            mark(catalog.stagedSlots, "staged");
            const all = [...statesByWork.entries()]
              .sort(byKey)
              .flatMap(([workId, states]) => {
                const w = catalog.works[workId];
                return w
                  ? [
                      {
                        slotId: w.slotId,
                        workId: w.workId,
                        configCommit: w.configCommit,
                        archive: w.archive,
                        inputArchiveId: w.lineage.inputArchiveId,
                        producer: w.producer,
                        recordKey: w.lineage.recordKey,
                        states,
                      },
                    ]
                  : [];
              });
            const end = Math.min(all.length, start + count);
            return {
              items: all.slice(start, end),
              nextOffset: end < all.length ? end : null,
              total: all.length,
            };
          });
        },
      ),
      nudge: r.handlers.object.exclusive(
        { ingressPrivate: true },
        async (
          ctx: r.ObjectContext,
          input: SharedPublishNudgeInput,
        ): Promise<void> => {
          let again = false;
          try {
            const result = await execute(ctx, input ?? {});
            again = result.again;
          } finally {
            if (input?.fromFleet || again)
              deps.done?.(ctx, { pubKey: ctx.key, again });
          }
        },
      ),
      run: r.handlers.object.exclusive(
        async (
          ctx: r.ObjectContext,
          request: { dryRun?: boolean } | null,
        ): Promise<SharedPublisherStatus> => {
          const result = await execute(
            ctx,
            {},
            { forceDryRun: Boolean(request?.dryRun) },
          );
          if (result.again) deps.done?.(ctx, { pubKey: ctx.key, again: true });
          return result.status;
        },
      ),
    },
  });

  return self;
}
