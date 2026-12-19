import { createHash, randomUUID } from "node:crypto";
import { createReadStream } from "node:fs";
import {
  copyFile,
  lstat,
  mkdir,
  readdir,
  readFile,
  rename,
  rm,
  writeFile,
} from "node:fs/promises";
import { join } from "node:path";
import { isDeepStrictEqual } from "node:util";
import * as r from "@restatedev/restate-sdk";
import { hashStream, type ArtifactStore } from "./artifact-store.ts";
import type { PublishState } from "./cli-publish.ts";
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
  githubAtlas,
  groupKey,
  lock,
  publicPage,
  readJson,
  short,
  type AtlasClient,
  type CountyPage,
} from "./mortgage-publish.ts";
import {
  publicationHandoff,
  publicationHandoffKey,
  publicationSlotKey,
  type ValidatedOutputLineage,
  type ValidatedOutputProducer,
  type ValidatedOutputRecord,
} from "./publication-handoff.ts";
import type { ResolveCli } from "./publish-run.ts";
import { due, type DueState } from "./publish-schedule.ts";

const INGEST_PAGE_SIZE = 50;
const MAX_INGEST_PAGES_PER_TURN = 4;
const MAX_BACKOFF_MS = 86400000;

export const sharedPublisherKey = (
  fips: string,
  publicationGroup: string,
): string => publicationHandoffKey(fips, publicationGroup);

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
  pinCursors: Record<string, number>;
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
  cids: string[];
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
  startedAt: number;
};

type PublisherState = SharedPublisherStatus & {
  inFlightIngest?: InFlightIngest;
};

type CatalogSlot = {
  slotId: string;
  workId: string;
  configCommit: string;
  county: CanonicalCounty;
  publicationGroup: string;
  archive: StorageArchiveRef;
  producer: ValidatedOutputProducer;
  lineage: ValidatedOutputLineage;
  cliVersion: string;
  recordedAt: number;
};

type CatalogLegacyRecord = {
  name: string;
  sha256: string;
  bytes: number;
  copiedFile: string;
};

type CatalogPending = SharedPublishPending & {
  slots: Record<string, CatalogSlot>;
  legacyNames: string[];
};

type Catalog = {
  version: 1;
  fips: string;
  groupKey: string;
  activePin?: string;
  pinCursors: Record<string, number>;
  ingestedWorks: number;
  stagedSlots: Record<string, CatalogSlot>;
  publishedSlots: Record<string, CatalogSlot>;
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

function toPendingSummary(p: CatalogPending): SharedPublishPending {
  return {
    pr: p.pr,
    cid: p.cid,
    snapshotHash: p.snapshotHash,
    configCommit: p.configCommit,
    slotCount: p.slotCount,
    changedCount: p.changedCount,
    proposedAt: p.proposedAt,
  };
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
    pinCursors: {},
    ingestedWorks: 0,
    stagedSlots: {},
    publishedSlots: {},
    legacyRecords: {},
    publishedLegacyNames: [],
    cids: [],
  };
}

function normalizeCatalog(c: Catalog): Catalog {
  return {
    ...c,
    ingestedWorks: c.ingestedWorks ?? 0,
    legacyRecords: c.legacyRecords ?? {},
    publishedLegacyNames: c.publishedLegacyNames ?? [],
  };
}

async function listDirSafe(dir: string): Promise<string[]> {
  try {
    return await readdir(dir);
  } catch (e) {
    const code = (e as NodeJS.ErrnoException).code;
    if (code === "ENOENT" || code === "ENOTDIR") return [];
    throw e;
  }
}

function emptyStatus(gKey: string): PublisherState {
  return {
    groupKey: gKey,
    stage: "idle",
    pinCursors: {},
    counts: {
      ingestedWorks: 0,
      activeSlots: 0,
      publishedSlots: 0,
      pendingSlots: 0,
      uploadedSlots: 0,
      legacyRecords: 0,
    },
    cids: [],
  };
}

async function writeJsonAtomic(path: string, value: unknown) {
  const tmp = `${path}.${randomUUID()}.tmp`;
  await writeFile(tmp, JSON.stringify(value, null, 2) + "\n");
  await rename(tmp, path);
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
    const catalog = normalizeCatalog(
      await readJson<Catalog>(catalogPath, emptyCatalog(fips, gKey)),
    );
    return await fn(catalog, () => writeJsonAtomic(catalogPath, catalog));
  } finally {
    await release();
  }
}

function computeSnapshotHash(
  slots: Record<string, CatalogSlot>,
  legacyRecords: Record<string, CatalogLegacyRecord> = {},
): string {
  const hash = createHash("sha256");
  for (const [slotId, entry] of Object.entries(slots).sort(([a], [b]) =>
    a < b ? -1 : a > b ? 1 : 0,
  )) {
    hash.update(
      JSON.stringify([
        "slot",
        slotId,
        entry.workId,
        entry.archive.sha256,
        entry.archive.bytes,
      ]) + "\n",
    );
  }
  for (const [name, rec] of Object.entries(legacyRecords).sort(([a], [b]) =>
    a < b ? -1 : a > b ? 1 : 0,
  )) {
    hash.update(JSON.stringify(["legacy", name, rec.sha256, rec.bytes]) + "\n");
  }
  return hash.digest("hex");
}

function effectiveSlotsOf(catalog: Catalog): Record<string, CatalogSlot> {
  return { ...catalog.publishedSlots, ...catalog.stagedSlots };
}

function countChanged(
  effective: Record<string, CatalogSlot>,
  published: Record<string, CatalogSlot>,
  legacyRecords: Record<string, CatalogLegacyRecord>,
  publishedLegacyNames: string[],
): number {
  let changed = 0;
  for (const [slotId, entry] of Object.entries(effective)) {
    const prev = published[slotId];
    if (
      !prev ||
      prev.workId !== entry.workId ||
      prev.archive.sha256 !== entry.archive.sha256
    )
      changed++;
  }
  const pubLegacy = new Set(publishedLegacyNames);
  for (const name of Object.keys(legacyRecords)) {
    if (!pubLegacy.has(name)) changed++;
  }
  return changed;
}

async function readLegacyAtlasPages(
  legacyDir: string,
): Promise<{ state: string; county: string; fips: string }[]> {
  const pages: { state: string; county: string; fips: string }[] = [];
  const countiesDir = join(legacyDir, "out", "atlas", "counties");
  for (const st of await listDirSafe(countiesDir)) {
    for (const file of await listDirSafe(join(countiesDir, st))) {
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

async function readRegularZipIntegrity(filePath: string) {
  const st = await lstat(filePath).catch((e) => {
    if ((e as NodeJS.ErrnoException).code === "ENOENT") return null;
    throw e;
  });
  if (!st) throw new Blocked(`Missing legacy validated file: ${filePath}`);
  if (!st.isFile() || st.size <= 0)
    throw new Blocked(
      `Legacy validated file must be a non-empty regular file: ${filePath}`,
    );
  return hashStream(createReadStream(filePath));
}

function workDirFor(root: string, fips: string, gKey: string): string {
  return join(root, "publish-shared", fips, gKey);
}

function atlasClientFor(dryRun: boolean, override?: AtlasClient): AtlasClient {
  if (override) return override;
  if (dryRun) return { page: publicPage };
  const token = process.env.ATLAS_GITHUB_TOKEN;
  if (!token) throw new Blocked("ATLAS_GITHUB_TOKEN is not set");
  return githubAtlas(token);
}

function ownerPayload(c: SharedInputCountyConfig) {
  return Buffer.from(
    JSON.stringify({ nodeId: c.owner, generation: c.generation }),
  );
}

function verifySlotBinding(
  entry: CatalogSlot,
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
  if (!transforms?.includes(producer.transformId)) return false;
  return plan.transforms[producer.transformId]?.dataset === producer.datasetId;
}

function toCatalogSlot(record: ValidatedOutputRecord): CatalogSlot {
  return {
    slotId: record.slotId,
    workId: record.workId,
    configCommit: record.configCommit,
    county: record.county,
    publicationGroup: record.publicationGroup,
    archive: record.archive,
    producer: record.producer,
    lineage: record.lineage,
    cliVersion: record.cliVersion,
    recordedAt: record.recordedAt,
  };
}

function publicStatus(s: PublisherState): SharedPublisherStatus {
  const { inFlightIngest: _ignored, ...rest } = s;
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
  async function resolveLiveConfig(
    fips: string,
    gKey: string,
    forceDryRun = false,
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
        publish: forceDryRun ? { ...c.publish, dryRun: true } : c.publish,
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
      forceDryRun?: boolean;
    },
  ): Promise<
    | { ok: true; assignment: FencedAssignment }
    | { ok: false; kind: "inactive" | "blocked"; reason: string }
  > {
    const resolved = await ctx.run("fence-config:" + stepLabel, () =>
      resolveLiveConfig(fips, gKey, Boolean(expectations?.forceDryRun)),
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

  async function execute(
    ctx: r.ObjectContext,
    input: SharedPublishNudgeInput,
    manual?: { forceDryRun?: boolean },
  ): Promise<{ status: SharedPublisherStatus; again: boolean }> {
    const { fips, groupKey: gKey } = parseKey(ctx.key);
    const s = (await ctx.get<PublisherState>("status")) ?? emptyStatus(gKey);
    const now = await ctx.date.now();

    const fenced = await fence(ctx, fips, gKey, "start", {
      expectedOwner: input.expectedOwner,
      expectedGeneration: input.expectedGeneration,
      expectedConfigCommit: input.expectedConfigCommit,
      forceDryRun: manual?.forceDryRun,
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
      const adoption = await ctx.run("adopt-legacy", async () => {
        try {
          const cfg = await deps.load();
          const publishRunsRoot = join(deps.root, "publish-runs");
          const dirNames = (await listDirSafe(publishRunsRoot)).sort();
          const candidates: {
            dirName: string;
            legacyDir: string;
            atlasMatches: boolean;
          }[] = [];

          for (const dirName of dirNames) {
            const legacyDir = join(publishRunsRoot, dirName, gKey);
            const hasState = await lstat(join(legacyDir, "state.json"))
              .then((st) => st.isFile())
              .catch(() => false);
            const validatedFiles = (
              await listDirSafe(join(legacyDir, "validated"))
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

          return await withCatalog(work, fips, gKey, async (catalog, save) => {
            if (catalog.legacyAdoption?.checked) {
              return {
                ok: true as const,
                adoption: catalog.legacyAdoption,
                legacyCount: Object.keys(catalog.legacyRecords).length,
                cids: catalog.cids,
                last: catalog.last,
                pending: catalog.pending
                  ? toPendingSummary(catalog.pending)
                  : undefined,
              };
            }

            if (!candidates.length) {
              catalog.legacyAdoption = { checked: true };
              await save();
              return {
                ok: true as const,
                adoption: catalog.legacyAdoption,
                legacyCount: 0,
                cids: catalog.cids,
              };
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
                  if (
                    parsed.nodeId &&
                    parsed.nodeId !== assignment.config.owner
                  )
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

            let legacyState: PublishState = { cids: [] };
            const stateFile = join(legacyDir, "state.json");
            const stateStat = await lstat(stateFile).catch((e) => {
              if ((e as NodeJS.ErrnoException).code === "ENOENT") return null;
              throw e;
            });
            if (stateStat) {
              if (!stateStat.isFile())
                throw new Blocked(
                  `Legacy state.json is not a regular file: ${stateFile}`,
                );
              try {
                const parsed = JSON.parse(
                  await readFile(stateFile, "utf8"),
                ) as PublishState;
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
            }

            const validatedDir = join(legacyDir, "validated");
            const validatedNames = (await listDirSafe(validatedDir))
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
              const { sha256: fileSha, bytes } =
                await readRegularZipIntegrity(srcPath);
              const copiedFile = `l-${String(i).padStart(6, "0")}-${fileSha.slice(0, 16)}.zip`;
              await copyFile(srcPath, join(destDir, copiedFile));
              legacyRecords[name] = {
                name,
                sha256: fileSha,
                bytes,
                copiedFile,
              };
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
                catalog.publishedLegacyNames
                  .filter((name) => legacyRecords[name])
                  .map((name) => [name, legacyRecords[name]]),
              );
              catalog.last = {
                pr: legacyState.last.pr,
                cid: legacyState.last.cid,
                snapshotHash: computeSnapshotHash({}, publishedSubset),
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
                pendingLegacyNames
                  .filter((name) => legacyRecords[name])
                  .map((name) => [name, legacyRecords[name]]),
              );
              catalog.pending = {
                pr: legacyState.pending.pr,
                cid: legacyState.pending.cid,
                snapshotHash: computeSnapshotHash({}, pendingSubset),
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
            return {
              ok: true as const,
              adoption: catalog.legacyAdoption,
              legacyCount: validatedNames.length,
              cids: catalog.cids,
              last: catalog.last,
              pending: catalog.pending
                ? toPendingSummary(catalog.pending)
                : undefined,
            };
          });
        } catch (e) {
          return classifyStepError(e);
        }
      });
      if (!adoption.ok) return recordFailure(ctx, s, assignment, adoption, now);
      s.legacyAdoption = adoption.adoption;
      s.counts.legacyRecords = adoption.legacyCount;
      mergeCids(s.cids, adoption.cids);
      if (adoption.last) s.last = adoption.last;
      if (adoption.pending) {
        s.pending = adoption.pending;
        s.counts.pendingSlots = adoption.pending.slotCount;
      }
      ctx.set("status", s);
    }

    // Step 1: Check pending PR status when not dry-run.
    if (s.pending && !publish.dryRun) {
      const prCheck = await ctx.run("check-pending-pr", async () => {
        try {
          const atlas = atlasClientFor(false, deps.atlas);
          if (!atlas.status)
            throw new Blocked(
              "Checking a pull request needs a GitHub Atlas client",
            );
          const prStatus = await atlas.status(publish.atlasRepo, s.pending!.pr);
          if (prStatus === "open")
            return { ok: true as const, outcome: "open" as const };
          return await withCatalog(work, fips, gKey, async (catalog, save) => {
            if (prStatus === "closed") {
              delete catalog.pending;
              await save();
              return { ok: true as const, outcome: "closed" as const };
            }
            const mergedPending = catalog.pending;
            if (mergedPending) {
              catalog.publishedSlots = { ...mergedPending.slots };
              catalog.publishedLegacyNames = [
                ...(mergedPending.legacyNames ?? []),
              ];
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
                cids: catalog.cids,
              };
            }
            return { ok: true as const, outcome: "merged" as const };
          });
        } catch (e) {
          return classifyStepError(e);
        }
      });
      if (!prCheck.ok) return recordFailure(ctx, s, assignment, prCheck, now);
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
          mergeCids(s.cids, prCheck.cids ?? []);
        }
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
      ctx.set("status", s);
      return { status: publicStatus(s), again: false };
    }

    if (s.activePin && s.activePin !== plan.configCommit) {
      const switched = await ctx.run("switch-pin", () =>
        withCatalog(work, fips, gKey, async (catalog, save) => {
          if (catalog.activePin !== plan.configCommit) {
            catalog.activePin = plan.configCommit;
            catalog.stagedSlots = {};
            await save();
          }
          return { activeSlots: Object.keys(effectiveSlotsOf(catalog)).length };
        }),
      );
      s.counts.activeSlots = switched.activeSlots;
      delete s.retryAttempt;
      delete s.nextRetryAt;
    }
    s.activePin = plan.configCommit;
    s.reason = reason;
    delete s.error;
    ctx.set("status", s);

    // Step 2: Bounded paged ingestion from PublicationHandoff.listOutputs for active pin only.
    let cursor = s.pinCursors[plan.configCommit] ?? 0;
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
          startedAt: now,
        };
      }
      if (!page.items.length) {
        cursor = Math.max(cursor, targetOffset);
        break;
      }
      const pageOffset = cursor;
      const ingested = await ctx.run("ingest-page:" + pageOffset, async () => {
        try {
          return await withCatalog(work, fips, gKey, async (catalog, save) => {
            if (catalog.activePin !== plan.configCommit) {
              catalog.activePin = plan.configCommit;
              catalog.stagedSlots = {};
            }
            const already = catalog.pinCursors[plan.configCommit] ?? 0;
            for (let i = 0; i < page.items.length; i++) {
              const idx = pageOffset + i;
              if (idx < already) continue;
              const rec = page.items[i];
              if (rec.configCommit !== plan.configCommit)
                throw new Blocked(
                  `Handoff commit mismatch: expected ${plan.configCommit}, got ${rec.configCommit}`,
                );
              const slot = toCatalogSlot(rec);
              verifySlotBinding(slot, fips, county.state, county.county, gKey);
              if (isPlannedProducer(plan, publicationGroup, rec.producer)) {
                catalog.stagedSlots[slot.slotId] = slot;
                catalog.ingestedWorks++;
              }
            }
            const nextCursor = Math.max(
              already,
              pageOffset + page.items.length,
            );
            catalog.pinCursors[plan.configCommit] = nextCursor;
            await save();
            return {
              ok: true as const,
              nextCursor,
              ingestedWorks: catalog.ingestedWorks,
              activeSlots: Object.keys(effectiveSlotsOf(catalog)).length,
            };
          });
        } catch (e) {
          return classifyStepError(e);
        }
      });
      if (!ingested.ok)
        return recordFailure(ctx, s, assignment, ingested, now, {
          updateAttempt: true,
        });
      cursor = ingested.nextCursor;
      s.pinCursors[plan.configCommit] = cursor;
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
    const buildStep = await ctx.run("build-snapshot", async () => {
      try {
        await verifyBeforeSideEffect(assignment, !publish.dryRun);
        const atlas = atlasClientFor(publish.dryRun, deps.atlas);
        return await withCatalog(work, fips, gKey, async (catalog, save) => {
          const effective = effectiveSlotsOf(catalog);
          const slotEntries = Object.entries(effective).sort(([a], [b]) =>
            a < b ? -1 : a > b ? 1 : 0,
          );
          const legacyEntries = Object.entries(catalog.legacyRecords).sort(
            ([a], [b]) => (a < b ? -1 : a > b ? 1 : 0),
          );
          const totalRecords = slotEntries.length + legacyEntries.length;
          if (!totalRecords)
            return { ok: true as const, action: "empty" as const, records: 0 };

          const snapshotHash = computeSnapshotHash(
            effective,
            catalog.legacyRecords,
          );
          const changedCount = countChanged(
            effective,
            catalog.publishedSlots,
            catalog.legacyRecords,
            catalog.publishedLegacyNames,
          );

          if (!publish.dryRun && catalog.pending?.snapshotHash === snapshotHash)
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
          if (publish.dryRun && s.lastBuild?.snapshotHash === snapshotHash)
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
            ...s.cids,
            ...(catalog.last?.cid ? [catalog.last.cid] : []),
            ...(catalog.pending?.cid ? [catalog.pending.cid] : []),
          ]);
          const foreign =
            publishedCid && !knownCids.has(publishedCid) ? publishedCid : null;
          if (foreign && !publish.allowReplace && !publish.dryRun)
            throw new Blocked(
              `${county.state}/${county.county} already publishes a ${gKey} group (${publishedCid}) this node did not publish; set publish.allowReplace after deciding how its records carry over`,
            );

          const out = join(work, "out");
          const groupDir = join(work, "group");
          await rm(out, { recursive: true, force: true });
          await rm(groupDir, { recursive: true, force: true });
          await mkdir(out, { recursive: true });
          await mkdir(groupDir, { recursive: true });

          for (const [slotId, entry] of slotEntries) {
            verifySlotBinding(entry, fips, county.state, county.county, gKey);
            if (
              entry.configCommit === plan.configCommit &&
              Object.hasOwn(catalog.stagedSlots, slotId) &&
              !isPlannedProducer(plan, publicationGroup, entry.producer)
            )
              throw new Blocked(
                `Unplanned producer ${entry.producer.datasetId}/${entry.producer.transformId} in slot ${slotId}`,
              );
            await deps.artifacts.materialize(
              entry.archive,
              join(groupDir, `${slotId}.zip`),
            );
          }

          for (const [, rec] of legacyEntries) {
            const legacySrc = join(work, "legacy-validated", rec.copiedFile);
            const actual = await readRegularZipIntegrity(legacySrc);
            if (actual.sha256 !== rec.sha256 || actual.bytes !== rec.bytes)
              throw new Blocked(
                `Adopted legacy archive corrupted: ${rec.name} (${rec.copiedFile})`,
              );
            await copyFile(legacySrc, join(groupDir, rec.copiedFile));
          }

          const { cli, version } = await deps.resolve();
          const pinned = pinnedCli(cli, plan.configCommit);
          const runCli = async (stepName: string, args: string[]) => {
            const res = await pinned(args);
            if (!res.ok)
              throw Error(`${stepName} failed: ${short(res.report)}`);
          };

          const car = join(out, `${county.county}-${gKey}.car`);
          await runCli("hash", [
            "hash",
            groupDir,
            "--output-zip",
            join(out, "hashed"),
            "--output-csv",
            join(out, "hash.csv"),
            "--output-car",
            car,
          ]);
          await runCli("validate", [
            "validate",
            car,
            "--output-csv",
            join(out, "car-validate.csv"),
          ]);

          const atlasPageFile = join(
            out,
            "atlas",
            "counties",
            county.state,
            county.county + ".json",
          );
          await mkdir(join(out, "atlas", "counties", county.state), {
            recursive: true,
          });
          if (page)
            await writeFile(
              atlasPageFile,
              JSON.stringify(page, null, 2) + "\n",
            );
          await runCli("export-tables", [
            "export-tables",
            car,
            "--output",
            join(out, "tables"),
            "--output-json",
            join(out, "tables-export.json"),
            "--atlas-page",
            atlasPageFile,
            "--county",
            county.county,
            "--state",
            county.state,
            "--fips",
            county.fips,
          ]);
          const updated = JSON.parse(
            await readFile(atlasPageFile, "utf8"),
          ) as CountyPage;
          if (page?.groups) {
            for (const [otherKey, otherEntry] of Object.entries(page.groups)) {
              if (otherKey === gKey) continue;
              if (!isDeepStrictEqual(updated.groups?.[otherKey], otherEntry))
                throw Error(
                  `export-tables altered unrelated Atlas group ${otherKey}`,
                );
            }
          }
          const entry = updated.groups?.[gKey];
          if (!entry?.cid) throw Error(`export-tables wrote no ${gKey} group`);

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
            ...(publish.dryRun
              ? ["", "**Dry run**: nothing was uploaded; do not merge."]
              : []),
          ].join("\n");
          await writeFile(join(out, "pr.md"), `# ${title}\n\n${body}\n`);

          if (publish.dryRun)
            return {
              ok: true as const,
              action: "dry-run" as const,
              records: totalRecords,
              snapshotHash,
              cid: entry.cid,
              cliVersion: version,
            };

          const allLegacyNames = legacyEntries.map(([name]) => name);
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
            tablesDir: join(out, "tables"),
            atlasPath,
            updatedContent: JSON.stringify(updated, null, 2) + "\n",
            title,
            body,
            cliVersion: version,
          };
        });
      } catch (e) {
        return classifyStepError(e);
      }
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
        mergeCids(s.cids, [buildStep.cid]);
        s.stage = "unchanged";
      } else {
        s.stage = buildStep.action;
      }
      s.lastAttempt = at;
      delete s.failingSince;
      delete s.retryAttempt;
      delete s.nextRetryAt;
      s.updatedAt = at;
      ctx.set("status", s);
      return { status: publicStatus(s), again: false };
    }

    // Step 4: Re-fence active plan before uploading & proposing.
    const refenceLive = async (label: string) => {
      const check = await fence(ctx, fips, gKey, label, {
        expectedOwner: assignment.config.owner,
        expectedGeneration: assignment.config.generation,
        expectedConfigCommit: plan.configCommit,
      });
      if (!check.ok || check.assignment.publish.dryRun) {
        const failAt = await ctx.date.now();
        if (!check.ok && check.kind === "blocked")
          return recordFailure(
            ctx,
            s,
            assignment,
            { ok: false, kind: "blocked", error: check.reason },
            failAt,
          );
        s.stage = "idle";
        s.updatedAt = failAt;
        ctx.set("status", s);
        return { status: publicStatus(s), again: false };
      }
      return null;
    };

    const abortedPreUpload = await refenceLive("pre-upload");
    if (abortedPreUpload) return abortedPreUpload;

    // Step 5: Upload CAR + tables and persist CID history before proposal.
    const uploadStep = await ctx.run("upload-artifacts", async () => {
      try {
        return await withCatalog(work, fips, gKey, async (catalog, save) => {
          const { cli } = await deps.resolve();
          const pinned = pinnedCli(cli, plan.configCommit);
          const out = join(work, "out");
          for (const [kind, file] of [
            ["car", buildStep.car],
            ["tables", buildStep.tablesDir],
          ]) {
            await verifyBeforeSideEffect(assignment, true);
            const res = await pinned([
              "upload",
              file,
              "--output-json",
              join(out, `upload-${kind}.json`),
            ]);
            if (!res.ok)
              throw Error(`upload of the ${kind} failed: ${short(res.report)}`);
          }
          mergeCids(catalog.cids, [buildStep.cid]);
          await save();
          return { ok: true as const };
        });
      } catch (e) {
        return classifyStepError(e);
      }
    });

    if (!uploadStep.ok)
      return recordFailure(
        ctx,
        s,
        assignment,
        uploadStep,
        await ctx.date.now(),
        {
          updateAttempt: true,
          scheduleRetry: true,
        },
      );

    mergeCids(s.cids, [buildStep.cid]);
    s.counts.uploadedSlots = buildStep.records;
    ctx.set("status", s);

    // Step 6: Re-fence before Atlas PR proposal.
    const abortedPrePropose = await refenceLive("pre-propose");
    if (abortedPrePropose) return abortedPrePropose;

    const proposeStep = await ctx.run("propose-pr", async () => {
      try {
        await verifyBeforeSideEffect(assignment, true);
        const atlas = atlasClientFor(false, deps.atlas);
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
        return await withCatalog(work, fips, gKey, async (catalog, save) => {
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
          return { ok: true as const, pr };
        });
      } catch (e) {
        return classifyStepError(e);
      }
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
    s.pending = {
      pr: proposeStep.pr,
      cid: buildStep.cid,
      snapshotHash: buildStep.snapshotHash,
      configCommit: plan.configCommit,
      slotCount: buildStep.records,
      changedCount: buildStep.changedCount,
      proposedAt: doneAt,
    };
    s.counts.pendingSlots = buildStep.records;
    s.stage = "published";
    s.lastAttempt = doneAt;
    delete s.failingSince;
    delete s.retryAttempt;
    delete s.nextRetryAt;
    s.updatedAt = doneAt;
    ctx.set("status", s);
    return { status: publicStatus(s), again: false };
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
            const catalog = normalizeCatalog(
              await readJson<Catalog>(
                join(work, "catalog.json"),
                emptyCatalog(fips, gKey),
              ),
            );
            const byWork = new Map<string, RetainedWorkRef>();
            const add = (
              slot: CatalogSlot,
              state: "staged" | "pending" | "published",
            ) => {
              const existing = byWork.get(slot.workId);
              if (existing) {
                if (!existing.states.includes(state))
                  existing.states.push(state);
                return;
              }
              byWork.set(slot.workId, {
                slotId: slot.slotId,
                workId: slot.workId,
                configCommit: slot.configCommit,
                archive: slot.archive,
                inputArchiveId: slot.lineage.inputArchiveId,
                producer: slot.producer,
                recordKey: slot.lineage.recordKey,
                states: [state],
              });
            };
            for (const slot of Object.values(catalog.publishedSlots))
              add(slot, "published");
            for (const slot of Object.values(catalog.pending?.slots ?? {}))
              add(slot, "pending");
            for (const slot of Object.values(catalog.stagedSlots))
              add(slot, "staged");
            const all = [...byWork.values()].sort((a, b) =>
              a.workId < b.workId ? -1 : a.workId > b.workId ? 1 : 0,
            );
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
            if (input?.fromFleet || again) {
              deps.done?.(ctx, { pubKey: ctx.key, again });
            }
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
          if (result.again) {
            deps.done?.(ctx, { pubKey: ctx.key, again: true });
          }
          return result.status;
        },
      ),
    },
  });

  return self;
}
