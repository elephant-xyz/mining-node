import { buildInputBytes, publicationStorage } from "./build-space.ts";
import {
  areOnIpfs,
  downloadBaseline,
  localBaseline,
  packCar,
  packedBaseline,
  lstatOrNull,
  protectOutput,
  discardFailedBuild,
  cacheCandidate,
  requireBaseline,
  pruneCars,
  recordsIn,
} from "./car-cache.ts";
import { cachedCid } from "./pack-car.ts";
import { createHash } from "node:crypto";
import {
  copyFile,
  link,
  lstat,
  mkdir,
  readFile,
  rm,
  writeFile,
} from "node:fs/promises";
import { basename, dirname, join } from "node:path";
import { setImmediate as breathe } from "node:timers/promises";
import * as r from "@restatedev/restate-sdk";
import { and, count, eq, lt, max, sql } from "drizzle-orm";
import {
  ArtifactIntegrityError,
  inspectArtifactFile,
  MissingArtifact,
  retireAdoptedZip,
  type ArtifactStore,
} from "./artifact-store.ts";
import {
  buildGroupCar,
  exportGroupCar,
  type CarBase,
  formatGroupPr,
  PACKAGE_FIELDS,
  listDir,
  type PublishState,
} from "./cli-publish.ts";
import {
  garbageCollectionConfig,
  isSharedInputCounty,
  validateVerificationSubset,
  verificationSubsetDigest,
  type Config,
  type CountyConfig,
  type SharedInputCountyConfig,
} from "./config.ts";
import {
  pinnedCli,
  planFingerprint,
  scriptsOf,
  type CountyPlan,
  type PinnedCountyPlan,
} from "./county-plan.ts";
import {
  isCurrentVersion,
  readAside,
  syncCountyDb,
  type CountyDb,
  type CountyDbs,
} from "./county-db.ts";
import { publications } from "./county-schema.ts";
import { canonicalCounty, resolveCounty } from "./fips.ts";
import { assertFips, clampPage, type CanonicalCounty } from "./input-state.ts";
import { ipfsApi, isLocalApi } from "./ipfs.ts";
import {
  Blocked,
  publishTimeouts,
  uploadGroupArtifacts,
  withoutSources,
  groupKey,
  keepFree,
  lock,
  LockBusy,
  NoSpace,
  readJson,
  readLast,
  short,
  writeJson,
  type AtlasClient,
  type Cli,
  type CountyPage,
  type Progress as MortgageProgress,
} from "./mortgage-publish.ts";
import { openYears } from "./open-years.ts";
import { dropPublishedYear } from "./published-years.ts";
import { publicationHandoffKey } from "./publication-handoff.ts";
import { atlasClient, type ResolveCli } from "./publish-run.ts";
import { due, type DueState } from "./publish-schedule.ts";
import { removeTree } from "./remove-tree.ts";
import {
  catalogDbPath,
  countMined,
  SharedPublisherCatalog,
  type CatalogLastMeta,
  type CatalogLegacyAdoption,
  type CatalogLegacyRecord,
  type CatalogMinedCounts,
  type CatalogPendingMeta,
  type CatalogRetainedPage,
  type CatalogRetainedWork,
  type CatalogSnapshotSummary,
  type InputMode,
  type CatalogWork,
  type ExpectedCatalogProgress,
  INGEST_PAGE_SIZE,
} from "./shared-publisher-catalog.ts";
import {
  isPlannedProducer,
  lostOutputs,
  outputsOf,
  positions,
  readOutputs,
  repeatedDocuments,
} from "./publication-list.ts";
import {
  keepDamaged,
  MATERIALIZE_CONCURRENCY,
  retireZip,
  verifySlotBinding,
} from "./publication-zips.ts";
import type { LimitUpload } from "./upload-lanes.ts";

const INGEST_PER_STEP = 25 * INGEST_PAGE_SIZE;
// Turns in Restate's journal have this many steps, so another number would
// break those that are under way during an update.
const MAX_INGEST_STEPS_PER_TURN = 4;
const MAX_BACKOFF_MS = 86400000;
// A CAR that waited this long for its upload takes the new records first.
const UPDATE_WAITING_MS = 3600_000;
// An update may cut an upload that is not older. It starts over after it, so
// each file is cut only once.
const MAY_CUT_MS = 30 * 60_000;

/**
 * The publishers with a call that has begun and not ended, and until when an
 * update may cut each one.
 */
export type PublishersAtWork = Map<string, number>;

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

export type SharedPublishPending = CatalogPendingMeta;
export type SharedPublishLast = CatalogLastMeta;

export type SharedPublisherCounts = {
  ingestedWorks: number;
  activeSlots: number;
  publishedSlots: number;
  pendingSlots: number;
  uploadedSlots: number;
  legacyRecords: number;
};

export type LegacyAdoptionSummary = CatalogLegacyAdoption;

export type SharedPublishBuild = {
  // Slots count upstream handoffs. A replacement can keep the CAR count flat.
  records?: number;
  snapshotHash: string;
  cid: string;
  slots: number;
  at: number;
  configCommit: string;
  pinCursor: number;
};

export type SharedPublishUpload = Pick<
  SharedPublishBuild,
  "snapshotHash" | "cid" | "slots"
> & {
  // The part of `slots` this node mined under the active pin.
  minedRecords?: number;
};

export type SharedPublisherStatus = DueState & {
  county?: CanonicalCounty;
  publicationGroup?: string;
  groupKey: string;
  stage: SharedPublishStage;
  reason?: "schedule" | "manual";
  activePin?: string;
  /** Reading a new version's list from the start: the counts are too low. */
  rereading?: boolean;
  errorPin?: string;
  fenceBlocked?: boolean;
  pinCursor: number;
  cliVersion?: string;
  error?: string;
  failingSince?: number;
  retryAttempt?: number;
  nextRetryAt?: number;
  /** The schedule under which the retry was planned. */
  retrySchedule?: string;
  counts: SharedPublisherCounts;
  // Read from the catalog on request; missing if the catalog cannot be read.
  mined?: CatalogMinedCounts;
  pending?: SharedPublishPending;
  last?: SharedPublishLast;
  lastBuild?: SharedPublishBuild;
  lastUpload?: SharedPublishUpload;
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

export type SharedCompactInput = SharedPublishNudgeInput & {
  lease?: number;
};

export type SharedCompactCompletion = {
  pubKey: string;
  lease?: number;
};

export type LegacyAdoptionHint = {
  version: 1;
  kind: "prepare" | "mortgage";
  entryName: string;
  owner: string;
  fips: string;
  groupKey: string;
};

export const legacyAdoptionHintPath = (
  root: string,
  fips: string,
  gKey: string,
) => join(root, "publish-shared", fips, gKey, "legacy-adoption-hint.json");

export type RetainedWorkRef = CatalogRetainedWork;
export type RetainedWorksPage = CatalogRetainedPage;

type InFlightIngest = {
  configCommit: string;
  targetOffset: number;
  reason: "schedule" | "manual";
};

type PublisherState = SharedPublisherStatus & {
  buildBase?: string | null;
  inFlightIngest?: InFlightIngest;
  forceDryRun?: boolean;
};

type FencedAssignment = {
  entryName: string;
  county: CanonicalCounty;
  publicationGroup: string;
  groupKey: string;
  config: SharedInputCountyConfig;
  publish: NonNullable<SharedInputCountyConfig["publish"]>;
  fingerprint: string;
  verificationSubset?: string;
  subsetSize?: number;
  plan: CountyPlan;
};

type StepFailure = {
  ok: false;
  /** Busy: the lock is taken, mostly by a killed call. Nothing has failed. */
  kind: "aborted" | "blocked" | "failed" | "busy";
  error: string;
  /** The CAR that had replaced its ZIPs by then. */
  built?: SharedPublishBuild;
};

class AssignmentAborted extends Error {}
class StoppedAfterBuild extends Error {
  readonly built: SharedPublishBuild;
  constructor(cause: unknown, built: SharedPublishBuild) {
    super("Stopped after the build", { cause });
    this.built = built;
  }
}

function classifyStepError(e: unknown): StepFailure {
  if (e instanceof StoppedAfterBuild)
    return { ...classifyStepError(e.cause), built: e.built };
  if (e instanceof AssignmentAborted)
    return { ok: false, kind: "aborted", error: e.message };
  if (e instanceof Blocked)
    return { ok: false, kind: "blocked", error: e.message };
  return {
    ok: false,
    kind: e instanceof LockBusy ? "busy" : "failed",
    error: e instanceof Error ? e.message : String(e),
  };
}

function parseKey(key: string): { fips: string; groupKey: string } {
  const parts = key.split("~");
  if (parts.length !== 2 || !/^[a-z0-9_]+$/.test(parts[1]))
    throw new r.TerminalError("Invalid SharedPublisher key: " + key);
  assertFips(parts[0]);
  return { fips: parts[0], groupKey: parts[1] };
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

function expectedProgress(
  s: PublisherState,
  options?: { allowClearedPending?: boolean },
): ExpectedCatalogProgress {
  return {
    legacyChecked: Boolean(s.legacyAdoption?.checked),
    activePin: s.activePin,
    pinCursor: s.pinCursor,
    ingestedWorks: s.counts.ingestedWorks,
    pendingPr: s.pending?.pr,
    hasLast: Boolean(s.last),
    publishedSlots: s.counts.publishedSlots,
    legacyRecords: s.counts.legacyRecords,
    allowClearedPending: options?.allowClearedPending,
  };
}

async function enforceWorkDirScope(
  work: string,
  verificationSubset?: string,
): Promise<void> {
  const scopeFile = join(work, "verification-scope.json");
  const stored = await readJson<{ verificationSubset?: unknown } | undefined>(
    scopeFile,
    undefined,
  );
  if (stored !== undefined) {
    if (
      typeof stored.verificationSubset !== "string" ||
      stored.verificationSubset !== verificationSubset
    )
      throw new Blocked(
        "Verification subset scope mismatch in publisher work directory; use a dedicated working directory",
      );
    return;
  }
  if (!verificationSubset) return;
  if (await lstat(catalogDbPath(work)).catch(() => null))
    throw new Blocked(
      "Cannot reuse county-wide publisher work directory for a verification subset; use a dedicated working directory",
    );
  await writeJson(scopeFile, { verificationSubset });
}

function computeLegacySnapshotHash(
  legacyRecords: Record<string, CatalogLegacyRecord>,
  names: readonly string[],
): string {
  const hash = createHash("sha256");
  for (const name of [...names].sort()) {
    const rec = legacyRecords[name];
    if (!rec) throw new Blocked(`Missing legacy record ${name}`);
    hash.update(JSON.stringify(["legacy", name, rec.sha256, rec.bytes]) + "\n");
  }
  return hash.digest("hex");
}

async function readLegacyAtlasPages(legacyDir: string) {
  const pages: CountyPage[] = [];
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
        pages.push(parsed as CountyPage);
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

export const ownerKey = (name: string) => "progress/owners/" + name + ".json";

export const ownerMarker = (c: CountyConfig) =>
  Buffer.from(
    JSON.stringify({
      nodeId: c.owner,
      generation: c.generation,
      verificationSubset: verificationSubsetDigest(c),
    }),
  );

/** Positions start at 0 and have no gaps, so the last one tells the count. */
export function countOutputs(
  db: CountyDb,
  group: string,
  configCommit: string,
) {
  const last = db
    .select({ position: max(publications.position) })
    .from(publications)
    .where(outputsOf(group, configCommit))
    .get()?.position;
  return (last ?? -1) + 1;
}

/** Compares the list with what the catalog has taken. */
const checkTaken = (
  db: CountyDb,
  plan: CountyPlan,
  group: string,
  catalog: SharedPublisherCatalog,
  cursor: number,
) =>
  catalog.checkTaken(
    db.$client,
    group,
    plan.configCommit,
    cursor,
    (plan.publications[group] ?? []).map((id) => [
      plan.transforms[id]?.dataset,
      id,
    ]),
  );

/**
 * Counts the outputs. A county database that lost some gives their positions
 * to other ones, which the cursor would skip for good. So every planned output
 * before the cursor must be the one the catalog took last for its slot, or
 * have a later one in the list.
 */
async function countKeptOutputs(
  listDb: () => CountyDb,
  plan: CountyPlan,
  group: string,
  catalog: SharedPublisherCatalog,
) {
  // Can be ahead of Restate's cursor, if the node stopped in between.
  const { pinCursor } = catalog.readMeta();
  const total = countOutputs(listDb(), group, plan.configCommit);
  if (total < pinCursor)
    throw lostOutputs(
      listDb,
      `The county database has ${total} outputs of ${group}, but ${pinCursor} were already taken from it; restore its latest copy`,
    );
  if (!pinCursor) return total;
  const { kept, lost } = await checkTaken(
    listDb(),
    plan,
    group,
    catalog,
    pinCursor,
  );
  if (kept !== pinCursor)
    throw lostOutputs(
      listDb,
      `The county database is missing outputs of ${group} before ${pinCursor}; restore its latest copy`,
    );
  if (lost !== null)
    throw lostOutputs(
      listDb,
      `The county database lost outputs of ${group}: number ${lost} was not taken, but the cursor is at ${pinCursor}; restore its latest copy`,
    );
  listDb();
  return total;
}

/** As in the index `publications_redone`. */
const isRedone = sql`${publications.lineage} ->> 'redoRun' IS NOT NULL`;

/** How many of a group's first outputs only replace an earlier one. */
export const countRedone = (
  db: CountyDb,
  group: string,
  configCommit: string,
  before?: number,
) =>
  db
    .$count(
      publications,
      and(
        outputsOf(group, configCommit),
        isRedone,
        before === undefined ? undefined : lt(publications.position, before),
      ),
    )
    .sync();

function clearRetry(s: PublisherState) {
  delete s.retryAttempt;
  delete s.nextRetryAt;
  delete s.retrySchedule;
}

function publicStatus({
  buildBase: _base,
  inFlightIngest: _ignored,
  forceDryRun: _dryRun,
  ...rest
}: PublisherState): SharedPublisherStatus {
  return rest;
}

export type LiveConfigDeps = {
  nodeId: string;
  storage: Config["storage"];
  archive: { get(key: string): Promise<Buffer | null> };
  load: () => Promise<Config>;
};

export type LiveCountyMatch = Omit<FencedAssignment, "plan" | "publish">;

export const inactive = (reason: string) =>
  ({ ok: false, kind: "inactive", reason }) as const;

export async function resolveLiveConfig(
  deps: LiveConfigDeps,
  fips: string,
  gKey: string,
): Promise<
  | { ok: true; match: LiveCountyMatch }
  | { ok: false; kind: "inactive" | "blocked"; reason: string }
> {
  const cfg = await deps.load();
  if (
    cfg.nodeId !== deps.nodeId ||
    JSON.stringify(cfg.storage) !== JSON.stringify(deps.storage)
  )
    return inactive("Node identity or storage changed");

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
  if (!sharedMatches.length) return inactive("County/group not active");

  const [{ entryName, c, canonical, publicationGroup }] = sharedMatches;
  if (!c.enabled) return inactive("County is disabled");
  if (c.owner !== cfg.nodeId) return inactive("Owner mismatch");
  const subset = validateVerificationSubset(entryName, c);
  const storedOwner = await deps.archive.get(ownerKey(entryName));
  if (!storedOwner?.equals(ownerMarker(c)))
    return inactive("Storage ownership marker mismatch");
  return {
    ok: true,
    match: {
      entryName,
      county: canonical,
      publicationGroup,
      groupKey: gKey,
      config: c,
      fingerprint: planFingerprint(entryName, c),
      ...(subset
        ? { verificationSubset: subset.digest, subsetSize: subset.size }
        : {}),
    },
  };
}

export function sharedPublisher(deps: {
  root: string;
  nodeId: string;
  storage: Config["storage"];
  archive: { get(key: string): Promise<Buffer | null> };
  artifacts: ArtifactStore;
  countyDbs: CountyDbs;
  load: () => Promise<Config>;
  resolve: ResolveCli;
  readPinnedPlan: (
    ctx: r.ObjectContext,
    countyName: string,
  ) => Promise<PinnedCountyPlan | null>;
  atlas?: AtlasClient;
  limitPublish?: <T>(fn: () => Promise<T>) => Promise<T>;
  /** Gives the place of a build to the next one while `fn` runs. */
  outsidePublish?: <T>(fn: () => Promise<T>, heavyNext: boolean) => Promise<T>;
  limitUpload?: LimitUpload;
  /** The node goes down: no command starts any more, and no step fails. */
  stopping?: AbortSignal;
  /** Replaced in tests. */
  areOnIpfs?: typeof areOnIpfs;
  /** Not while the node may still return to a release that cannot unpack. */
  mayPackCars?: () => boolean;
  /** Not while the node may still return to a release that needs them all. */
  mayDropYears?: () => boolean;
  /** Whether an update waits, so that no publish or compaction may begin. */
  updating?: () => boolean;
  atWork?: PublishersAtWork;
  done?: (ctx: r.ObjectContext, result: SharedPublishCompletion) => void;
  compactDone?: (ctx: r.ObjectContext, result: SharedCompactCompletion) => void;
}) {
  let packing = false;
  // One year at a time for all groups: the gateway limits what a node may ask.
  let dropping = false;
  // Why the documents of a group stay, to say it once and not at each pass.
  const keptYears = new Map<string, string>();
  const resolveCli: ResolveCli = async () => {
    const resolved = await deps.resolve();
    const cli: Cli = async (...args) => {
      deps.stopping?.throwIfAborted();
      return resolved.cli(...args);
    };
    return { ...resolved, cli };
  };
  const runPublishLimited = <T>(fn: () => Promise<T>): Promise<T> =>
    deps.limitPublish ? deps.limitPublish(fn) : fn();
  const runUploadLimited: LimitUpload = (car, fn) =>
    deps.limitUpload ? deps.limitUpload(car, fn) : fn();
  async function resolvePublisherConfig(
    fips: string,
    gKey: string,
    cfg?: Config,
  ): Promise<
    | { ok: true; match: Omit<FencedAssignment, "plan"> }
    | { ok: false; kind: "inactive" | "blocked"; reason: string }
  > {
    const resolved = await resolveLiveConfig(
      cfg ? { ...deps, load: async () => cfg } : deps,
      fips,
      gKey,
    );
    if (!resolved.ok) return resolved;
    if (!resolved.match.config.publish?.enabled)
      return inactive("Publishing is not enabled");
    if (
      resolved.match.config.publish.pausedGroups?.includes(
        resolved.match.publicationGroup,
      )
    )
      return inactive("Publishing this group is paused");
    return {
      ok: true,
      match: { ...resolved.match, publish: resolved.match.config.publish },
    };
  }

  async function fence(
    ctx: r.ObjectContext,
    fips: string,
    gKey: string,
    stepLabel: string,
    expectations?: SharedPublishNudgeInput,
  ): Promise<
    | { ok: true; assignment: FencedAssignment }
    | { ok: false; kind: "inactive" | "blocked"; reason: string }
  > {
    const resolved = await ctx.run("fence-config:" + stepLabel, () =>
      resolvePublisherConfig(fips, gKey),
    );
    if (!resolved.ok) return resolved;
    const { match } = resolved;
    if (
      (expectations?.expectedOwner &&
        match.config.owner !== expectations.expectedOwner) ||
      (expectations?.expectedGeneration !== undefined &&
        match.config.generation !== expectations.expectedGeneration)
    )
      return inactive("Stale owner or generation fence");
    const pinned = await deps.readPinnedPlan(ctx, match.entryName);
    if (!pinned || pinned.fingerprint !== match.fingerprint)
      return inactive("Active plan missing or superseded");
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
      return inactive("Stale config commit fence");
    return { ok: true, assignment: { ...match, plan } };
  }

  const namedForReplacement = (a: Omit<FencedAssignment, "plan">) =>
    a.publish.replaceGroups?.[a.publicationGroup];

  /** Whether `foreignCid` goes without its records. Throws if it must stay. */
  function replacesForeignCid(
    live: Omit<FencedAssignment, "plan">,
    foreignCid: string,
    dryRun: boolean,
  ) {
    const { county, groupKey: gKey, publish } = live;
    const named = namedForReplacement(live);
    if (named) {
      if (named === foreignCid) return true;
      throw new Blocked(
        `${county.state}/${county.county} lists ${foreignCid} as its ${gKey} group, but publish.replaceGroups names ${named}; check the records of the listed group first`,
      );
    }
    // A verification draft writes a fresh branch, leaving the existing group
    // and any production proposal untouched.
    if (
      !dryRun &&
      !publish.allowReplace &&
      publish.verificationId === undefined
    )
      throw new Blocked(
        `${county.state}/${county.county} already publishes a ${gKey} group (${foreignCid}) this node did not publish; set publish.allowReplace after deciding how its records carry over`,
      );
    return false;
  }

  async function verifyBeforeSideEffect(
    assignment: FencedAssignment,
    requireLive: boolean,
    foreignCid?: string | null,
    cfg?: Config,
  ): Promise<Omit<FencedAssignment, "plan">> {
    const resolved = await resolvePublisherConfig(
      assignment.county.fips,
      assignment.groupKey,
      cfg,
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
      live.publish.carBaseline?.gateway !==
        assignment.publish.carBaseline?.gateway ||
      live.publish.verificationId !== assignment.publish.verificationId ||
      namedForReplacement(live) !== namedForReplacement(assignment) ||
      (requireLive && live.publish.dryRun)
    )
      throw new AssignmentAborted("Assignment or publish settings changed");
    if (requireLive && foreignCid) replacesForeignCid(live, foreignCid, false);
    return live;
  }

  function recordFailure(
    ctx: r.ObjectContext,
    s: PublisherState,
    assignment: FencedAssignment,
    failure: StepFailure,
    at: number,
    options?: { updateAttempt?: boolean; scheduleRetry?: boolean },
  ): { status: SharedPublisherStatus; again: boolean } {
    if (failure.built) s.lastBuild = failure.built;
    if (failure.kind === "aborted") {
      s.stage = "idle";
      s.updatedAt = at;
      ctx.set("status", s);
      return { status: publicStatus(s), again: false };
    }
    const busy = failure.kind === "busy";
    s.stage = failure.kind === "busy" ? "building" : failure.kind;
    s.error = failure.error.slice(0, 500);
    s.errorPin = assignment.plan.configCommit;
    if (!busy) s.failingSince ??= at;
    if (options?.updateAttempt) s.lastAttempt = at;
    s.updatedAt = at;
    if (failure.kind === "blocked") {
      clearRetry(s);
    } else if (options?.scheduleRetry) {
      const { retryMs } = assignment.config;
      let delayMs = retryMs;
      if (!busy) {
        s.retryAttempt = (s.retryAttempt ?? 0) + 1;
        delayMs = Math.min(MAX_BACKOFF_MS, retryMs * 2 ** (s.retryAttempt - 1));
      }
      s.nextRetryAt = at + delayMs;
      s.retrySchedule = JSON.stringify(assignment.publish.schedule ?? null);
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
    clearRetry(s);
    delete s.forceDryRun;
    s.updatedAt = at;
    ctx.set("status", s);
    return { status: publicStatus(s), again: false };
  }

  async function checkCleanup(assignment: FencedAssignment) {
    const cfg = await deps.load();
    if (!publicationStorage(cfg.garbageCollection).cleanBuildFiles)
      throw new AssignmentAborted("Garbage collection settings changed");
    await verifyBeforeSideEffect(assignment, true, undefined, cfg);
  }

  const zipsOf = (
    { county, publicationGroup }: FencedAssignment,
    key: string,
  ) => ({ key, county, publicationGroup, storageRoot: deps.storage.root });

  /** Deletes the scanned documents of one published year, if one may go. */
  async function dropDocuments({
    catalog,
    assignment,
    atlasPath,
    ...o
  }: {
    catalog: SharedPublisherCatalog;
    assignment: FencedAssignment;
    atlasPath: string;
    work: string;
    now: number;
    output: string;
    signal?: AbortSignal;
  }) {
    const { plan, publish, publicationGroup, groupKey: gKey } = assignment;
    const { fips } = assignment.county;
    const field = PACKAGE_FIELDS[gKey];
    const identity = plan.publicationIdentities?.[publicationGroup];
    const gc = garbageCollectionConfig(await deps.load());
    if (!field || !identity || !gc.dropPublishedYears) return;
    if (dropping || !deps.mayDropYears?.()) return;
    dropping = true;
    try {
      const { cli } = await resolveCli();
      await dropPublishedYear({
        ...o,
        catalog,
        fips,
        groupKey: gKey,
        field,
        identity,
        cli: keepFree(
          groupCli(cli, plan, gKey, catalog),
          publicationStorage(gc),
        ),
        openYears: async () =>
          openYears(deps.countyDbs.get(fips), plan, publicationGroup, {
            ...catalog.readMeta(),
            waiting: await catalog.changedSources(),
            withRejected: gc.dropYearsWithRejected,
          }),
        kept: (why) => {
          const group = `${fips}~${gKey}`;
          if (keptYears.get(group) === why) return;
          keptYears.set(group, why);
          console.log(`[publish] ${group}: the documents of ${why}`);
        },
        listed: async () => {
          const atlas = getAtlas(publish, false);
          const page = await atlas.page(publish.atlasRepo, atlasPath, true);
          return page?.groups?.[gKey]?.cid;
        },
        served: (cids) =>
          (deps.areOnIpfs ?? areOnIpfs)(cids, publish.carBaseline?.gateway),
        ownIpfs: isLocalApi(ipfsApi()),
        check: () => checkCleanup(assignment),
        stopping: deps.stopping,
      });
    } catch (e) {
      if (e instanceof AssignmentAborted || deps.stopping?.aborted) throw e;
      console.warn(`Documents of ${fips}~${gKey} stay: ${e}`);
    } finally {
      dropping = false;
    }
  }

  const isCached = async (work: string, cid: string) =>
    (await listDir(join(work, "cars"))).some((name) => cachedCid(name) === cid);

  /**
   * Deletes what the newest CAR replaced, if that one is `intact`. The published
   * CAR goes as well, before the newest one is uploaded, if IPFS has it.
   */
  async function reclaim(
    catalog: SharedPublisherCatalog,
    assignment: FencedAssignment,
    work: string,
    key: string,
    now: number,
    intact: () => Promise<boolean>,
    extraKeep: readonly (string | undefined)[] = [],
  ) {
    const newest = catalog.newestCar()!;
    const { last, pending } = catalog.readMeta();
    if (catalog.hasTakenZips()) {
      if (!(await intact())) return;
      await checkCleanup(assignment);
      await catalog.retireTakenZips(zipsOf(assignment, key), () =>
        checkCleanup(assignment),
      );
    }
    const published = last?.cid ?? newest.atlasCid;
    const keep = new Set(
      [newest.cid, pending?.cid, published, ...extraKeep].filter(
        (cid) => typeof cid === "string",
      ),
    );
    // Every later build starts from the newest CAR, which has these records too.
    if (
      published &&
      published !== newest.cid &&
      published !== pending?.cid &&
      (await isCached(work, published))
    ) {
      const list = catalog.packagedAs(published);
      const roots = list ? catalog.yearsOf(list).map(({ root }) => root) : [];
      const served = await (deps.areOnIpfs ?? areOnIpfs)(
        [list ?? published, ...roots],
        assignment.publish.carBaseline?.gateway,
      );
      if (served) keep.delete(published);
    }
    const { retention } = garbageCollectionConfig(await deps.load());
    await pruneCars(work, keep, retention.previousCarDays, now, async () => {
      if (!(await intact())) return false;
      await checkCleanup(assignment);
      return true;
    });
  }

  async function retirePublished(
    catalog: SharedPublisherCatalog,
    assignment: FencedAssignment,
    work: string,
    key: string,
    cid: string,
  ) {
    const retire = (entry: CatalogWork) =>
      retireZip(deps.artifacts, zipsOf(assignment, key), entry, () =>
        checkCleanup(assignment),
      );
    await catalog.forEachSlot(
      (_, entry) => retire(entry),
      "published",
      MATERIALIZE_CONCURRENCY,
    );
    await catalog.retireReplaced(
      cid,
      (entry) => retire(entry).catch(keepDamaged),
      MATERIALIZE_CONCURRENCY,
    );
    await catalog.forEachLegacyRecord(
      async (name, rec) => {
        await retireAdoptedZip(work, name, rec, () => checkCleanup(assignment));
      },
      "published",
      MATERIALIZE_CONCURRENCY,
    );
  }

  /** Whether there is a published ZIP that no cleanup has deleted. */
  async function hasKeptZips(catalog: SharedPublisherCatalog, work: string) {
    // Thrown to end the walk: a group can have millions of ZIPs.
    const found = Symbol();
    const check = async (path: string) => {
      if (await lstatOrNull(path)) throw found;
    };
    try {
      await catalog.forEachSlot(
        (_, { archive }) => check(join(deps.storage.root, archive.location)),
        "unchanged",
        MATERIALIZE_CONCURRENCY,
      );
      await catalog.forEachLegacyRecord(
        (name) => check(join(work, "legacy-validated", name)),
        "unchanged",
        MATERIALIZE_CONCURRENCY,
      );
    } catch (e) {
      if (e !== found) throw e;
      return true;
    }
    return false;
  }

  /** The CLI of a plan, which knows what the CARs of the group may lack. */
  const groupCli = (
    cli: Cli,
    plan: CountyPlan,
    gKey: string,
    catalog: SharedPublisherCatalog,
  ) =>
    withoutSources(
      pinnedCli(cli, scriptsOf(plan)),
      PACKAGE_FIELDS[gKey],
      catalog.missingYears(),
    );

  const getAtlas = (publish: FencedAssignment["publish"], dryRun: boolean) =>
    deps.atlas ?? atlasClient({ ...publish, dryRun });

  /** Not before the migration, and not by itself while an update waits. */
  async function mayBegin(ctx: r.ObjectContext, fips: string, byHand = false) {
    const begins = await ctx.run("county-migrated", async () => {
      if (!byHand && deps.updating?.()) return false;
      if (!deps.countyDbs.migrated(fips)) return false;
      // At once, so that no update can miss it.
      deps.atWork?.set(ctx.key, 0);
      return true;
    });
    // A repeated call does not run the step above again. It can join an upload
    // that has begun.
    if (begins && !deps.atWork?.has(ctx.key)) deps.atWork?.set(ctx.key, 0);
    return begins;
  }

  /** Such a block has no links, so it is no CAR but a list of packages. */
  const isRawCid = (cid: string) => cid.startsWith("bafkrei");

  /** The CAR that an Atlas page lists for the group, also one in packages. */
  const listedCar = (
    catalog: SharedPublisherCatalog,
    page: CountyPage | null | undefined,
    gKey: string,
  ) => catalog.carOf(page?.groups?.[gKey]?.cid);

  /** The Atlas page. The public copy will do only if it lists `cid`. */
  async function atlasPage(
    atlas: AtlasClient,
    { publish, groupKey: gKey }: FencedAssignment,
    path: string,
    catalog: SharedPublisherCatalog,
    cid: string | undefined,
  ) {
    if (cid) {
      const page = await atlas.page(publish.atlasRepo, path);
      if (listedCar(catalog, page, gKey) === cid) return page;
    }
    return atlas.page(publish.atlasRepo, path, true);
  }

  const isPendingAhead = (
    catalogPending: { pr: string; cid: string } | undefined,
    expected: { pr: string; cid: string },
    lastUploadCid?: string,
    liveCid?: string,
  ) =>
    Boolean(
      catalogPending &&
      catalogPending.pr === expected.pr &&
      lastUploadCid === catalogPending.cid &&
      (!liveCid || liveCid === catalogPending.cid),
    );

  async function reconcilePendingOnCatalog(
    catalog: SharedPublisherCatalog,
    atlas: AtlasClient,
    assignment: FencedAssignment,
    atlasPath: string,
    now: number,
    prStatus: "closed" | "merged",
    pendingRef: { pr: string; cid: string },
    options?: { keepAttemptCid?: string; lastUploadCid?: string },
  ): Promise<{
    outcome: "closed" | "merged";
    last?: SharedPublishLast;
    pending?: SharedPublishPending;
    publishedSlots?: number;
    activeSlots: number;
  }> {
    const { county, groupKey: gKey } = assignment;
    const activeSlots = () => catalog.readMeta().activeSlots;
    const meta = catalog.readMeta();
    const page =
      prStatus === "merged"
        ? await atlasPage(atlas, assignment, atlasPath, catalog, pendingRef.cid)
        : null;
    const liveCid = listedCar(catalog, page, gKey);
    if (
      prStatus === "merged" &&
      meta.last?.pr === pendingRef.pr &&
      (!meta.pending ||
        (meta.pending.pr !== pendingRef.pr &&
          options?.lastUploadCid === meta.pending.cid))
    ) {
      return {
        outcome: "merged",
        last: meta.last,
        ...(meta.pending ? { pending: meta.pending } : {}),
        publishedSlots: catalog.publishedSlotsCount(),
        activeSlots: activeSlots(),
      };
    }
    if (
      meta.pending &&
      meta.pending.cid !== pendingRef.cid &&
      !isPendingAhead(meta.pending, pendingRef, options?.lastUploadCid, liveCid)
    )
      throw new Blocked(
        "Publisher catalog pending CAR disagrees with Restate; restore work directory before continuing",
      );
    if (prStatus === "closed") {
      if (!options?.keepAttemptCid) await catalog.clearPending();
      return { outcome: "closed", activeSlots: activeSlots() };
    }
    if (liveCid && meta.pending?.cid === liveCid) {
      const promoted = await catalog.promotePendingToPublished(
        now,
        pendingRef.pr,
        options?.keepAttemptCid,
      );
      return { outcome: "merged", ...promoted, activeSlots: activeSlots() };
    }
    if (
      liveCid &&
      meta.pending &&
      liveCid !== options?.keepAttemptCid &&
      catalog.readAttempt(liveCid)
    ) {
      const promoted = await catalog.promoteAttemptToPublished(
        liveCid,
        now,
        pendingRef.pr,
        options?.keepAttemptCid,
      );
      return { outcome: "merged", ...promoted, activeSlots: activeSlots() };
    }
    if (liveCid && liveCid !== pendingRef.cid && !catalog.hasCid(liveCid)) {
      if (!options?.keepAttemptCid) await catalog.clearPending();
    } else if (!meta.pending) {
      throw new Blocked(
        "Publisher catalog lost pending PR state tracked by Restate; restore work directory before continuing",
      );
    } else if (!options?.keepAttemptCid) {
      throw Error(
        `Atlas page for ${county.state}/${county.county} ${gKey} does not yet reflect merged PR ${pendingRef.pr} (expected ${pendingRef.cid}, saw ${liveCid ?? "none"})`,
      );
    }
    return { outcome: "closed", activeSlots: activeSlots() };
  }

  async function cleanupCatalog(input: {
    catalog: SharedPublisherCatalog;
    s: PublisherState;
    assignment: FencedAssignment;
    atlas?: AtlasClient;
    atlasPath: string;
    work: string;
    key: string;
    now: number;
    effectiveDryRun: boolean;
    changedCount?: number;
  }) {
    const { catalog, s, assignment, atlasPath, work, key, now } = input;
    const { plan, county, groupKey: gKey, publish } = assignment;
    const liveAtlas = () => input.atlas ?? getAtlas(publish, false);
    const identity = plan.publicationIdentities?.[assignment.publicationGroup];
    const meta = catalog.readMeta();
    const newest = catalog.newestCar();
    const builds = catalog.carBuilds(
      identity && JSON.stringify([publish.atlasRepo, key, identity]),
    );
    const gc = garbageCollectionConfig(await deps.load());
    const storage = publicationStorage(gc);
    const cleanup =
      !input.effectiveDryRun &&
      !publish.verificationId &&
      storage.cleanBuildFiles;
    if (cleanup) {
      if (
        s.pending &&
        meta.pending &&
        meta.pending.cid !== s.pending.cid &&
        !isPendingAhead(meta.pending, s.pending, s.lastUpload?.cid)
      )
        throw new Blocked(
          "Publisher catalog pending CAR disagrees with Restate; restore work directory before continuing",
        );
      if (
        s.last &&
        meta.last?.cid !== s.last.cid &&
        !(
          meta.last &&
          catalog.hasCid(s.last.cid) &&
          listedCar(
            catalog,
            await atlasPage(
              liveAtlas(),
              assignment,
              atlasPath,
              catalog,
              meta.last.cid,
            ),
            gKey,
          ) === meta.last.cid
        )
      )
        throw new Blocked(
          "Publisher catalog published CAR disagrees with Restate; restore work directory before continuing",
        );
      if (
        newest &&
        s.lastBuild &&
        s.lastBuild.cid !== newest.cid &&
        !catalog.hasCid(s.lastBuild.cid) &&
        !catalog.readAttempt(s.lastBuild.cid) &&
        (await catalog.changedInputs()) > 0 &&
        (await isCached(work, s.lastBuild.cid))
      )
        throw new Blocked(
          "Publisher catalog lost latest build CAR tracked by Restate; restore work directory before continuing",
        );
    }
    let base: CarBase | undefined;
    let kept = false;
    const recovery = {
      previousOutput: join(work, "out", `${county.county}-${gKey}.car`),
      minFreeBytes: Math.ceil(storage.reserveGB * 1e9),
    };
    if (newest && cleanup) {
      await reclaim(
        catalog,
        assignment,
        work,
        key,
        now,
        async () => {
          // Only a build unpacks a CAR, or the deletion of ZIPs that are in it.
          if (!base) {
            const pinned = groupCli(
              (await resolveCli()).cli,
              plan,
              gKey,
              catalog,
            );
            if (
              !catalog.hasTakenZips() &&
              (await packedBaseline(work, newest.cid, pinned))
            )
              return true;
            const path = await localBaseline(
              work,
              newest.cid,
              pinned,
              recovery,
            );
            if (path) base = { cid: newest.cid, path };
          }
          return !!base;
        },
        [s.pending?.cid, s.last?.cid, s.lastBuild?.cid],
      );
    } else if (identity && cleanup) {
      const last = meta.last;
      const attempts = builds.attempts();
      const keep = new Set(attempts);
      if (last) keep.add(last.cid);
      if (s.last) keep.add(s.last.cid);
      if (meta.pending) keep.add(meta.pending.cid);
      if (s.pending) keep.add(s.pending.cid);
      if (s.lastBuild) keep.add(s.lastBuild.cid);

      if (
        !last &&
        (await listDir(join(work, "cars"))).some((name) => {
          const cid = cachedCid(name);
          return cid && !keep.has(cid);
        })
      ) {
        const head = await liveAtlas().page(publish.atlasRepo, atlasPath, true);
        const cid = listedCar(catalog, head, gKey);
        if (cid) keep.add(cid);
      }

      // An idle pass should only need to fetch Atlas and validate a potentially
      // very large CAR when something is actually going to be deleted.
      const confirm = async (download: boolean) => {
        if (last && !base) {
          const pinned = groupCli(
            (await resolveCli()).cli,
            plan,
            gKey,
            catalog,
          );
          const intact =
            !download && (await packedBaseline(work, last.cid, pinned));
          const path = intact
            ? null
            : download && !catalog.packagedAs(last.cid)
              ? await requireBaseline(
                  work,
                  last.cid,
                  pinned,
                  publish.carBaseline?.gateway,
                  recovery,
                )
              : await localBaseline(work, last.cid, pinned, recovery);
          // A missing live CAR is already protected by CID. A damaged
          // cache still warrants suspending deletion until repaired.
          if (!path && !intact && (await isCached(work, last.cid)))
            return false;
          const head = await atlasPage(
            liveAtlas(),
            assignment,
            atlasPath,
            catalog,
            last.cid,
          );
          const listed = listedCar(catalog, head, gKey);
          // An own proposal can have merged since. Its CAR stays as well.
          if (
            !listed ||
            ![last.cid, meta.pending?.cid, ...attempts].includes(listed)
          )
            throw new Blocked("Atlas no longer references the confirmed CAR");
          if (path) base = { cid: last.cid, path };
        }
        await checkCleanup(assignment);
        return true;
      };
      const settled = !meta.pending && !attempts.length && last;
      // A group published before it had a record key goes through one build with
      // it, as only such a build lets its ZIPs go.
      if (settled && (builds.isUnchecked(last) || builds.isFull(last.cid))) {
        kept = await hasKeptZips(catalog, work);
        if (!kept && !(input.changedCount ?? (await catalog.changedInputs())))
          await builds.finish(last);
      } else if (settled && builds.needsCompaction(last)) {
        if (
          (await catalog.computeSnapshotSummary(true)).snapshotHash !==
          last.snapshotHash
        )
          throw new Blocked(
            "Published snapshot does not match the confirmed CAR",
          );
        await confirm(true);
        await retirePublished(catalog, assignment, work, key, last.cid);
        await builds.finish(last);
      }
      await pruneCars(work, keep, gc.retention.previousCarDays, now, () =>
        confirm(false),
      );
    }
    return { base, kept, cleanup, storage, recovery };
  }

  // Restate repeats a call when it loses the connection to this node, but the
  // work goes on here. So the repeat takes over the steps of the try before it,
  // running or finished. Only the last call of each publisher is kept.
  type Call = { id: string; steps: Map<string, Promise<unknown>> };
  const calls = new Map<string, Call>();
  function callOf(ctx: r.ObjectContext): Call {
    const { id } = ctx.request();
    let call = calls.get(ctx.key);
    if (call?.id !== id) {
      call = { id, steps: new Map() };
      calls.set(ctx.key, call);
    }
    return call;
  }

  function makeStep(ctx: r.ObjectContext, { steps }: Call) {
    return <T extends { ok: boolean }>(name: string, fn: () => Promise<T>) =>
      ctx.run<T | StepFailure>(name, () => {
        const work =
          (steps.get(name) as Promise<T | StepFailure> | undefined) ??
          fn().catch((e) => {
            if (deps.stopping?.aborted) throw e;
            return classifyStepError(e);
          });
        steps.set(name, work);
        return work;
      });
  }

  /**
   * Where a turn stopped with more to take. If the next one goes on there in
   * the same process, no taken output can have been lost in between: a copy of
   * a county database is only restored while the node is stopped.
   */
  const ended = new Map<string, number>();

  const catalogOpener =
    (
      key: string,
      call: Call,
      work: string,
      { plan, publicationGroup, verificationSubset }: FencedAssignment,
    ) =>
    async <T>(
      expected: ExpectedCatalogProgress | undefined,
      fn: (catalog: SharedPublisherCatalog) => Promise<T>,
    ): Promise<T> => {
      const release = await lock(work);
      try {
        // Restate killed this one. The files in out/ may be of the next one.
        if (calls.get(key) !== call)
          throw new AssignmentAborted("Another call has started");
        await enforceWorkDirScope(work, verificationSubset);
        const catalog = (await SharedPublisherCatalog.open(work, {
          createIfMissing: true,
          expected,
          // With an identity, `elephant-cli hash` compares the versions.
          newer: plan.publicationIdentities?.[publicationGroup]
            ? undefined
            : await readJson(join(work, "replaced-legacy.json"), {}),
        }))!;
        try {
          return await fn(catalog);
        } finally {
          await catalog.close();
        }
      } finally {
        await release();
      }
    };

  async function checkPendingPr(
    step: ReturnType<typeof makeStep>,
    openCatalog: ReturnType<typeof catalogOpener>,
    s: PublisherState,
    assignment: FencedAssignment,
    atlasPath: string,
    now: number,
  ): Promise<{ ok: true; changed: boolean } | StepFailure> {
    const prCheck = await step("check-pending-pr", async () => {
      const atlas = getAtlas(assignment.publish, false);
      if (!atlas.status)
        throw new Blocked(
          "Checking a pull request needs a GitHub Atlas client",
        );
      const prStatus = await atlas.status(
        assignment.publish.atlasRepo,
        s.pending!.pr,
      );
      if (prStatus === "open") {
        // All groups of a county share a file, so each merge puts the others
        // in conflict, also a group that has nothing new to publish.
        if (atlas.refresh && !assignment.publish.verificationId)
          try {
            // Atlas knows a CAR that went out as packages by its list.
            const listedAs =
              PACKAGE_FIELDS[assignment.groupKey] &&
              (await openCatalog(
                expectedProgress(s, { allowClearedPending: true }),
                async (catalog) => catalog.packagedAs(s.pending!.cid),
              ));
            await atlas.refresh({
              repo: assignment.publish.atlasRepo,
              url: s.pending!.pr,
              path: atlasPath,
              group: groupKey(assignment.publicationGroup),
              cid: listedAs ?? s.pending!.cid,
              verify: async (listed) => {
                const own =
                  !listed ||
                  (await openCatalog(
                    expectedProgress(s, { allowClearedPending: true }),
                    async (catalog) => catalog.hasCid(catalog.carOf(listed)),
                  ));
                // `allowReplace` also needs its records in the CAR: the next
                // publish checks that.
                if (!own && namedForReplacement(assignment) !== listed)
                  throw new Blocked(
                    `publish.replaceGroups does not name ${listed}`,
                  );
                await verifyBeforeSideEffect(assignment, true);
              },
            });
          } catch (e) {
            console.warn(`Could not refresh ${s.pending!.pr}: ${e}`);
          }
        if (s.lastUpload && s.lastUpload.cid !== s.pending!.cid) {
          const synced = await openCatalog(
            expectedProgress(s, { allowClearedPending: true }),
            async (catalog) => {
              const meta = catalog.readMeta();
              return isPendingAhead(meta.pending, s.pending!, s.lastUpload!.cid)
                ? { pending: meta.pending!, activeSlots: meta.activeSlots }
                : null;
            },
          );
          if (synced)
            return { ok: true as const, outcome: "open" as const, ...synced };
        }
        return { ok: true as const, outcome: "open" as const };
      }
      return openCatalog(
        expectedProgress(s, { allowClearedPending: true }),
        async (catalog) => {
          const res = await reconcilePendingOnCatalog(
            catalog,
            atlas,
            assignment,
            atlasPath,
            now,
            prStatus,
            s.pending!,
            { lastUploadCid: s.lastUpload?.cid },
          );
          return { ok: true as const, ...res };
        },
      );
    });
    if (!prCheck.ok) return prCheck;
    if (prCheck.outcome === "open") {
      if ("pending" in prCheck && prCheck.pending) {
        s.pending = prCheck.pending;
        s.counts.pendingSlots = prCheck.pending.slotCount;
        s.counts.activeSlots = prCheck.activeSlots ?? s.counts.activeSlots;
        return { ok: true, changed: true };
      }
      return { ok: true, changed: false };
    }
    if (prCheck.pending) {
      s.pending = prCheck.pending;
      s.counts.pendingSlots = prCheck.pending.slotCount;
    } else {
      delete s.pending;
      s.counts.pendingSlots = 0;
    }
    s.counts.activeSlots = prCheck.activeSlots ?? s.counts.activeSlots;
    if (prCheck.outcome === "closed") delete s.lastUpload;
    if (prCheck.outcome === "merged" && prCheck.last) {
      s.last = prCheck.last;
      s.counts.publishedSlots =
        prCheck.publishedSlots ?? s.counts.publishedSlots;
    }
    return { ok: true, changed: true };
  }

  async function compactGroup(
    ctx: r.ObjectContext,
    input: SharedCompactInput,
  ): Promise<void> {
    const { fips, groupKey: gKey } = parseKey(ctx.key);
    const s = await ctx.get<PublisherState>("status");
    if (!s || !(await mayBegin(ctx, fips))) return;
    const now = await ctx.date.now();
    const call = callOf(ctx);
    const step = makeStep(ctx, call);

    const fenced = await fence(ctx, fips, gKey, "compact", input);
    if (!fenced.ok) return;
    const assignment = fenced.assignment;
    const { plan, county, publicationGroup, publish } = assignment;
    if (publish.dryRun || publish.verificationId) return;
    if (!plan.publicationIdentities?.[publicationGroup]) return;

    const atlasPath = `counties/${county.state}/${county.county}.json`;
    const work = workDirFor(deps.root, fips, gKey);
    const openCatalog = catalogOpener(ctx.key, call, work, assignment);

    if (s.pending) {
      const prCheck = await checkPendingPr(
        step,
        openCatalog,
        s,
        assignment,
        atlasPath,
        now,
      );
      if (!prCheck.ok) {
        if (prCheck.kind !== "aborted")
          console.warn(
            `Compact PR check skipped for ${ctx.key}: ${prCheck.error}`,
          );
        return;
      }
      if (prCheck.changed) {
        s.updatedAt = now;
        ctx.set("status", s);
      }
    }

    const compacted = await step("compact-storage", async () => {
      const gc = garbageCollectionConfig(await deps.load());
      if (!publicationStorage(gc).cleanBuildFiles) return { ok: true as const };
      if (!(await lstatOrNull(catalogDbPath(work))))
        return { ok: true as const };
      await verifyBeforeSideEffect(assignment, true);
      await openCatalog(expectedProgress(s), async (catalog) => {
        const { recovery } = await cleanupCatalog({
          catalog,
          s,
          assignment,
          atlasPath,
          work,
          key: ctx.key,
          now,
          effectiveDryRun: false,
        });
        await dropDocuments({
          catalog,
          assignment,
          atlasPath,
          work,
          now,
          output: recovery.previousOutput,
          signal: ctx.request?.()?.attemptCompletedSignal,
        });
        if (packing) return;
        packing = true;
        try {
          for (const name of await listDir(join(work, "cars"))) {
            const cid = cachedCid(name);
            // Until its upload is confirmed, a CAR is needed as it is.
            if (!cid || !name.endsWith(".car") || !catalog.hasCid(cid))
              continue;
            await checkCleanup(assignment);
            if (!garbageCollectionConfig(await deps.load()).packCars) return;
            if (!deps.mayPackCars?.()) return;
            const { cli } = await resolveCli();
            await packCar(
              work,
              cid,
              recovery.previousOutput,
              groupCli(cli, plan, gKey, catalog),
              ctx.request?.()?.attemptCompletedSignal,
            );
          }
        } finally {
          packing = false;
        }
      });
      return { ok: true as const };
    });
    if (!compacted.ok && compacted.kind !== "aborted") {
      console.warn(
        `Compact storage skipped for ${ctx.key}: ${compacted.error}`,
      );
    }
  }

  async function execute(
    ctx: r.ObjectContext,
    input: SharedPublishNudgeInput,
    manual?: { forceDryRun?: boolean },
  ): Promise<{ status: SharedPublisherStatus; again: boolean }> {
    const { fips, groupKey: gKey } = parseKey(ctx.key);
    const s = (await ctx.get<PublisherState>("status")) ?? emptyStatus(gKey);
    // Calls queued by the previous release arrive before the migration has run.
    if (!(await mayBegin(ctx, fips, Boolean(manual))))
      return { status: publicStatus(s), again: false };
    const now = await ctx.date.now();
    const call = callOf(ctx);
    const step = makeStep(ctx, call);

    const fenced = await fence(ctx, fips, gKey, "start", input);
    if (!fenced.ok) {
      if (fenced.kind === "blocked") {
        s.stage = "blocked";
        s.fenceBlocked = true;
        s.error = fenced.reason.slice(0, 500);
        s.failingSince ??= now;
        s.updatedAt = now;
        ctx.set("status", s);
      }
      return { status: publicStatus(s), again: false };
    }
    if (s.fenceBlocked) {
      delete s.fenceBlocked;
      if (s.stage === "blocked") {
        // A retry without a failure behind it waits for a busy lock.
        if (s.nextRetryAt === undefined) s.stage = "idle";
        else s.stage = s.retryAttempt === undefined ? "building" : "failed";
        delete s.error;
        if (s.stage === "idle") delete s.errorPin;
        delete s.failingSince;
      }
    }
    const assignment = fenced.assignment;
    const { plan, county, publicationGroup, publish, verificationSubset } =
      assignment;
    // Identities use the manifest label (e.g. "Sales History"), while
    // the Atlas page and local workspace use the normalized group key.
    const identity = plan.publicationIdentities?.[publicationGroup];
    const work = workDirFor(deps.root, fips, gKey);
    const openCatalog = catalogOpener(ctx.key, call, work, assignment);

    s.county = county;
    s.publicationGroup = publicationGroup;
    s.armedAt ??= now;
    s.updatedAt = now;

    // Step 0: One-time safe legacy adoption from publish-runs/<config name>/<groupKey>
    // (legacy prepare) or publish/<config name> (legacy MortgagePublisher).
    if (!s.legacyAdoption?.checked) {
      const adoption = await step("adopt-legacy", async () => {
        const rawHint = await readJson<LegacyAdoptionHint | null>(
          legacyAdoptionHintPath(deps.root, fips, gKey),
          null,
        );
        const hint =
          rawHint &&
          rawHint.version === 1 &&
          rawHint.owner === assignment.config.owner &&
          rawHint.fips === county.fips &&
          rawHint.groupKey === gKey &&
          typeof rawHint.entryName === "string" &&
          rawHint.entryName.length > 0
            ? rawHint
            : null;

        const publishRunsRoot = join(deps.root, "publish-runs");
        const candidates: {
          dirName: string;
          legacyDir: string;
          atlasMatches: boolean;
          validatedNames: string[];
          hinted: boolean;
        }[] = [];

        for (const dirName of (await listDir(publishRunsRoot)).sort()) {
          const legacyDir = join(publishRunsRoot, dirName, gKey);
          const hasState = await lstat(join(legacyDir, "state.json"))
            .then((st) => st.isFile())
            .catch(() => false);
          const validatedNames = (await listDir(join(legacyDir, "validated")))
            .filter((f) => f.endsWith(".zip"))
            .sort();
          if (!hasState && !validatedNames.length) continue;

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
          const atlasMatches = atlasPages.length > 0;
          const hinted = hint?.kind === "prepare" && hint.entryName === dirName;
          const matchesByName =
            dirName === assignment.entryName ||
            hinted ||
            resolveCounty(dirName, { state: county.state }).fips ===
              county.fips;
          if (matchesByName || atlasMatches)
            candidates.push({
              dirName,
              legacyDir,
              atlasMatches,
              validatedNames,
              hinted,
            });
        }

        // Legacy MortgagePublisher stores validated loan ZIPs under
        // data/publish/<entry>/loans/<key>/transformed.zip and last.json.
        const mortgageCandidates: {
          dirName: string;
          legacyDir: string;
          atlasMatches: boolean;
          keys: string[];
          hinted: boolean;
        }[] = [];
        if (gKey === "mortgage" && !candidates.length) {
          const mortgageRoot = join(deps.root, "publish");
          for (const dirName of (await listDir(mortgageRoot)).sort()) {
            if (dirName.startsWith(".")) continue;
            const legacyDir = join(mortgageRoot, dirName);
            const hinted =
              hint?.kind === "mortgage" && hint.entryName === dirName;
            const matchesByName =
              dirName === assignment.entryName ||
              hinted ||
              resolveCounty(dirName, { state: county.state }).fips ===
                county.fips;
            if (!matchesByName) continue;
            const hasLast = await lstat(join(legacyDir, "last.json"))
              .then((st) => st.isFile())
              .catch(() => false);
            const progress = await readJson<MortgageProgress>(
              join(legacyDir, "state.json"),
              { loans: {} },
            );
            const loanDirs = (await listDir(join(legacyDir, "loans"))).sort();
            const keys: string[] = [];
            for (const key of loanDirs) {
              const sLoan = progress.loans[key];
              if (sLoan?.error) continue;
              if (
                progress.plan?.inputs &&
                sLoan?.input !== progress.plan.inputs[key]
              )
                continue;
              const zipPath = join(legacyDir, "loans", key, "transformed.zip");
              const ok = await lstat(zipPath)
                .then((st) => st.isFile() && st.size > 0)
                .catch(() => false);
              if (ok) keys.push(key);
            }
            if (!hasLast && !keys.length) continue;
            const atlasPages = await readLegacyAtlasPages(legacyDir);
            const conflictingPage = atlasPages.find(
              (p) =>
                p.fips !== county.fips ||
                p.state !== county.state ||
                p.county !== county.county,
            );
            if (conflictingPage) {
              if (dirName === assignment.entryName || hinted)
                throw new Blocked(
                  `Legacy mortgage directory publish/${dirName} has Atlas county mismatch`,
                );
              continue;
            }
            mortgageCandidates.push({
              dirName,
              legacyDir,
              atlasMatches: atlasPages.length > 0,
              keys,
              hinted,
            });
          }
        }

        if (
          (candidates.length > 0 || mortgageCandidates.length > 0) &&
          verificationSubset
        )
          throw new Blocked(
            "Cannot adopt legacy publish-runs into a verification subset scope; use a dedicated working directory",
          );
        const preferHinted = <T extends { hinted: boolean }>(list: T[]) =>
          list.length > 1 && list.some((c) => c.hinted)
            ? list.filter((c) => c.hinted)
            : list;
        const preferredPrepare = preferHinted(candidates);
        if (preferredPrepare.length > 1)
          throw new Blocked(
            `Ambiguous legacy publish-runs directories for ${county.state}/${county.county} (${county.fips}) ${gKey}: ${preferredPrepare.map((c) => `publish-runs/${c.dirName}/${gKey}`).join(", ")}; resolve duplicates before adopting`,
          );
        const preferredMortgage = preferHinted(mortgageCandidates);
        if (preferredMortgage.length > 1)
          throw new Blocked(
            `Ambiguous legacy mortgage publish directories for ${county.state}/${county.county} (${county.fips}): ${preferredMortgage.map((c) => `publish/${c.dirName}`).join(", ")}; resolve duplicates before adopting`,
          );

        const verifyOwnership = async (
          dirName: string,
          label: string,
          atlasMatches: boolean,
          hinted: boolean,
        ) => {
          if (dirName === assignment.entryName || hinted) return;
          const marker = await deps.archive.get(ownerKey(dirName));
          let ownerOk = !marker;
          try {
            const id = marker && JSON.parse(String(marker)).nodeId;
            ownerOk ||= !id || id === assignment.config.owner;
          } catch {}
          if (!atlasMatches || !ownerOk)
            throw new Blocked(
              `Found legacy directory ${label} that may belong to ${county.state}/${county.county} (${county.fips}), but cannot verify unambiguous ownership for config entry ${assignment.entryName}; rename or clean up the legacy directory before adopting`,
            );
        };

        return openCatalog(expectedProgress(s), async (catalog) => {
          const summary = () => {
            const meta = catalog.readMeta();
            return {
              ok: true as const,
              adoption: meta.legacyAdoption!,
              legacyCount: catalog.legacyRecordsCount(),
              last: meta.last,
              pending: meta.pending,
            };
          };
          if (catalog.readMeta().legacyAdoption?.checked) return summary();
          if (!preferredPrepare.length && !preferredMortgage.length) {
            await catalog.saveLegacyAdoption({ adoption: { checked: true } });
            return summary();
          }

          if (!preferredPrepare.length && preferredMortgage.length) {
            const [{ dirName, legacyDir, atlasMatches, keys, hinted }] =
              preferredMortgage;
            await verifyOwnership(
              dirName,
              `publish/${dirName}`,
              atlasMatches,
              hinted,
            );
            const lastSaved = await readLast(legacyDir);
            const destDir = join(work, "legacy-validated");
            await mkdir(destDir, { recursive: true });
            const legacyRecords: Record<string, CatalogLegacyRecord> = {};
            for (const key of keys) {
              const name = key + ".zip";
              const srcPath = join(legacyDir, "loans", key, "transformed.zip");
              const { sha256: fileSha, bytes } =
                await inspectLegacyZip(srcPath);
              await copyFile(srcPath, join(destDir, name));
              legacyRecords[name] = { sha256: fileSha, bytes };
            }
            const publishedLegacyNames = (lastSaved?.keys ?? [])
              .map((k) => k + ".zip")
              .filter((name) => Object.hasOwn(legacyRecords, name))
              .sort();
            const last: SharedPublishLast | undefined = lastSaved?.cid
              ? {
                  pr: lastSaved.pr,
                  cid: lastSaved.cid,
                  snapshotHash: computeLegacySnapshotHash(
                    legacyRecords,
                    publishedLegacyNames,
                  ),
                  slotCount: publishedLegacyNames.length,
                  publishedAt: lastSaved.at ?? now,
                }
              : undefined;
            await catalog.saveLegacyAdoption({
              adoption: {
                checked: true,
                adopted: {
                  sourceWorkDir: legacyDir,
                  recordCount: keys.length,
                  adoptedAt: now,
                },
              },
              legacyRecords,
              publishedLegacyNames,
              pendingLegacyNames: [],
              cids: [...(lastSaved?.cids ?? []), lastSaved?.cid],
              last,
            });
            return summary();
          }

          const [{ dirName, legacyDir, atlasMatches, validatedNames, hinted }] =
            preferredPrepare;
          await verifyOwnership(
            dirName,
            `publish-runs/${dirName}/${gKey}`,
            atlasMatches,
            hinted,
          );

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
          for (const name of validatedNames) {
            const srcPath = join(validatedDir, name);
            const { sha256: fileSha, bytes } = await inspectLegacyZip(srcPath);
            await copyFile(srcPath, join(destDir, name));
            legacyRecords[name] = { sha256: fileSha, bytes };
          }

          const publishedLegacyNames = [
            ...new Set(legacyState.published ?? []),
          ].sort();
          const last: SharedPublishLast | undefined = legacyState.last?.cid
            ? {
                pr: legacyState.last.pr,
                cid: legacyState.last.cid,
                snapshotHash: computeLegacySnapshotHash(
                  legacyRecords,
                  publishedLegacyNames,
                ),
                slotCount: publishedLegacyNames.length,
                publishedAt: now,
              }
            : undefined;

          const pendingLegacyNames = legacyState.pending
            ? [
                ...new Set([
                  ...publishedLegacyNames,
                  ...legacyState.pending.names,
                ]),
              ].sort()
            : [];
          const pending: SharedPublishPending | undefined = legacyState.pending
            ? {
                pr: legacyState.pending.pr,
                cid: legacyState.pending.cid,
                snapshotHash: computeLegacySnapshotHash(
                  legacyRecords,
                  pendingLegacyNames,
                ),
                slotCount: pendingLegacyNames.length,
                changedCount: legacyState.pending.names.length,
                proposedAt: now,
              }
            : undefined;

          await catalog.saveLegacyAdoption({
            adoption: {
              checked: true,
              adopted: {
                sourceWorkDir: legacyDir,
                recordCount: validatedNames.length,
                adoptedAt: now,
              },
            },
            legacyRecords,
            publishedLegacyNames,
            pendingLegacyNames,
            cids: [
              ...legacyState.cids,
              legacyState.last?.cid,
              legacyState.pending?.cid,
            ],
            last,
            pending,
          });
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
    // A new schedule can put a group on hold, so an earlier retry must not run.
    if (
      s.retrySchedule !== undefined &&
      s.retrySchedule !== JSON.stringify(publish.schedule ?? null)
    ) {
      clearRetry(s);
      if (s.stage === "building") {
        s.stage = "idle";
        delete s.error;
        delete s.errorPin;
      }
    }
    const isRetryDue =
      (s.stage === "failed" || s.stage === "building") &&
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

    const forceDryRun = manual
      ? Boolean(manual.forceDryRun)
      : s.inFlightIngest || isRetryDue
        ? Boolean(s.forceDryRun)
        : false;
    if (forceDryRun) s.forceDryRun = true;
    else delete s.forceDryRun;
    const effectiveDryRun = forceDryRun || publish.dryRun;

    const atlasPath = `counties/${county.state}/${county.county}.json`;

    if (s.pending && !effectiveDryRun) {
      const prCheck = await checkPendingPr(
        step,
        openCatalog,
        s,
        assignment,
        atlasPath,
        now,
      );
      if (!prCheck.ok)
        return recordFailure(ctx, s, assignment, prCheck, now, {
          updateAttempt: true,
          scheduleRetry: true,
        });
      ctx.set("status", s);
    }

    // A change of the configuration moves the list: read none of it meanwhile.
    const listDb = () => {
      const db = deps.countyDbs.get(fips);
      if (!isCurrentVersion(db, plan))
        throw new AssignmentAborted("Configuration changed");
      return db;
    };

    // Switch active pin in one place. Reading the list again takes long for a
    // large group, so go on in it if the new version would take the same.
    if (s.activePin !== plan.configCommit) {
      const { rereading } = s;
      if (s.activePin) s.rereading = true;
      ctx.set("status", s);
      const switched = await step("switch-pin", () =>
        openCatalog(expectedProgress(s), async (catalog) => {
          const { activePin, pinCursor } = catalog.readMeta();
          let same = false;
          // A switch that is done only has to be recorded, even if the county
          // has another version by now.
          if (pinCursor && activePin !== plan.configCommit) {
            const { kept, lost, complete } = await checkTaken(
              listDb(),
              plan,
              publicationGroup,
              catalog,
              pinCursor,
            );
            same = kept === pinCursor && lost === null && !!complete;
            // The cursor must never survive a power cut that these outputs do not.
            if (same) await syncCountyDb(listDb());
            listDb();
          }
          const meta = await catalog.switchPin(plan.configCommit, same);
          return {
            ok: true as const,
            pinCursor: meta.pinCursor,
            ingestedWorks: meta.ingestedWorks,
            activeSlots: meta.activeSlots,
          };
        }),
      );
      if (!switched.ok)
        return recordFailure(ctx, s, assignment, switched, now, {
          updateAttempt: true,
          scheduleRetry: true,
        });
      s.activePin = plan.configCommit;
      // The last result was about the previous version.
      s.stage = "ingesting";
      s.pinCursor = switched.pinCursor;
      // Unless the switch before this one has not read all of it yet.
      if (s.pinCursor && !rereading) delete s.rereading;
      s.counts.ingestedWorks = switched.ingestedWorks;
      s.counts.activeSlots = switched.activeSlots;
      s.counts.uploadedSlots = 0;
      delete s.lastUpload;
      clearRetry(s);
    }
    s.reason = reason;
    delete s.error;
    delete s.errorPin;
    ctx.set("status", s);

    // Step 2: Bounded paged ingestion of the active pin's validated outputs.
    // Set inside the steps: a replayed one has not looked at the database.
    let verifiedPrefix = ended.get(ctx.key) === s.pinCursor;
    ended.delete(ctx.key);
    const ingest = async (
      catalog: SharedPublisherCatalog,
      from: number,
      to: number,
    ) => {
      const db = listDb();
      const end = Math.min(from + INGEST_PER_STEP, to);
      // The cursor must never survive a power cut that these outputs do not. So
      // all of them have to be there before the sync, not only the last one.
      const [[found]] = await readAside<[number]>(
        db,
        db
          .select({ found: count() })
          .from(publications)
          .where(
            and(
              outputsOf(publicationGroup, plan.configCommit),
              positions(from, end),
            ),
          ),
      );
      if (found !== end - from)
        throw lostOutputs(
          listDb,
          `Expected outputs ${from} to ${end - 1} of ${publicationGroup}, found ${found}`,
        );
      await syncCountyDb(db);
      listDb();
      return catalog
        .ingestOutputs({
          countyDb: db.$client.location()!,
          key: ctx.key,
          county,
          publicationGroup,
          plan,
          from,
          to: end,
        })
        .finally(listDb);
    };
    if (!s.inFlightIngest) {
      const counted = await step("count-outputs", () =>
        openCatalog(expectedProgress(s), async (catalog) => {
          const total = await countKeptOutputs(
            listDb,
            plan,
            publicationGroup,
            catalog,
          );
          await syncCountyDb(listDb());
          listDb();
          verifiedPrefix = true;
          return { ok: true as const, total };
        }),
      );
      if (!counted.ok)
        return recordFailure(ctx, s, assignment, counted, now, {
          updateAttempt: true,
          scheduleRetry: true,
        });
      s.inFlightIngest = {
        configCommit: plan.configCommit,
        targetOffset: counted.total,
        reason,
      };
    }
    const { targetOffset } = s.inFlightIngest;
    for (
      let steps = 0;
      steps < MAX_INGEST_STEPS_PER_TURN && s.pinCursor < targetOffset;
      steps++
    ) {
      const pageOffset = s.pinCursor;
      // Reading and saving share one step: after a crash both run again, and
      // the catalog skips what it already has.
      const ingested = await step("ingest-page:" + pageOffset, () =>
        openCatalog(expectedProgress(s), async (catalog) => {
          if (!verifiedPrefix)
            await countKeptOutputs(listDb, plan, publicationGroup, catalog);
          verifiedPrefix = true;
          return {
            ok: true as const,
            ...(await ingest(catalog, pageOffset, targetOffset)),
          };
        }),
      );
      if (!ingested.ok)
        return recordFailure(ctx, s, assignment, ingested, now, {
          updateAttempt: true,
        });
      s.pinCursor = ingested.nextCursor;
      s.counts.ingestedWorks = ingested.ingestedWorks;
      s.counts.activeSlots = ingested.activeSlots;
    }

    if (s.pinCursor < targetOffset) {
      if (verifiedPrefix) ended.set(ctx.key, s.pinCursor);
      s.stage = "ingesting";
      s.updatedAt = await ctx.date.now();
      ctx.set("status", s);
      return { status: publicStatus(s), again: true };
    }

    delete s.inFlightIngest;
    delete s.rereading;
    s.stage = "building";
    ctx.set("status", s);

    // Step 3: Materialize frozen snapshot, run hash -> validate -> export-tables.
    // The proposed or published CAR `cid` has all current records.
    const settle = async (
      catalog: SharedPublisherCatalog,
      cid: string,
      summary: CatalogSnapshotSummary,
      carRecords?: number,
    ) => {
      const { pending, last } = catalog.readMeta();
      const { snapshotHash, totalRecords: slotCount, changedCount } = summary;
      const build = {
        ok: true as const,
        carRecords,
        records: slotCount,
        snapshotHash,
        cid,
      };
      if (pending?.cid === cid) {
        const updated = await catalog.updatePendingFromEffective(
          snapshotHash,
          slotCount,
          changedCount,
        );
        return {
          ...build,
          action: "unchanged" as const,
          pr: updated?.pr ?? pending.pr,
          pending: updated,
        };
      }
      const pr = last?.cid === cid ? last.pr : undefined;
      const recovered = await catalog.recoverPublishedFromEffective({
        cid,
        pr,
        snapshotHash,
        configCommit: plan.configCommit,
        slotCount,
        publishedAt: now,
      });
      return {
        ...build,
        action: "recovered-published" as const,
        publishedSlots: recovered.publishedSlots,
        pr,
        last: recovered.last,
      };
    };
    const buildSnapshot = async (limited = true, inParts = true) => {
      const live = await verifyBeforeSideEffect(assignment, !effectiveDryRun);
      const atlas = getAtlas(publish, effectiveDryRun);
      const pre = await openCatalog(expectedProgress(s), async (catalog) => {
        if (!verifiedPrefix)
          await countKeptOutputs(listDb, plan, publicationGroup, catalog);
        const meta = catalog.readMeta();
        const summary = await catalog.computeSnapshotSummary();
        if (
          !effectiveDryRun &&
          live.subsetSize !== undefined &&
          summary.totalRecords > live.subsetSize
        )
          throw new Blocked("Snapshot exceeds verification subset size");
        const newest = catalog.newestCar();
        if (!summary.totalRecords && !newest)
          return {
            done: {
              ok: true as const,
              action: "empty" as const,
              records: 0,
            },
          };

        const { base, kept, cleanup, storage, recovery } = await cleanupCatalog(
          {
            catalog,
            s,
            assignment,
            atlas,
            atlasPath,
            work,
            key: ctx.key,
            now,
            effectiveDryRun,
            changedCount: summary.changedCount,
          },
        );
        const current = meta.pending ?? meta.last;
        // Only the CAR tells what is left to publish once there is a newest one.
        // ZIPs that were kept go through a build before the CAR replaces them.
        const same = kept
          ? null
          : newest && !effectiveDryRun
            ? current?.cid === newest.cid &&
              !(await catalog.changedInputs()) &&
              current
            : !effectiveDryRun &&
                meta.pending?.snapshotHash === summary.snapshotHash
              ? meta.pending
              : !summary.changedCount &&
                  meta.last?.snapshotHash === summary.snapshotHash
                ? meta.last
                : effectiveDryRun &&
                    s.lastBuild?.snapshotHash === summary.snapshotHash
                  ? s.lastBuild
                  : null;
        // The CAR has the records of this version through an earlier one.
        if (same && same.snapshotHash !== summary.snapshotHash)
          return {
            done: await settle(catalog, same.cid, summary, newest?.records),
          };
        if (same)
          return {
            done: {
              ok: true as const,
              action: "unchanged" as const,
              records: summary.totalRecords,
              snapshotHash: summary.snapshotHash,
              cid: same.cid,
              carRecords: same.cid === newest?.cid ? newest.records : undefined,
              pending: undefined as SharedPublishPending | undefined,
              ...("pr" in same && same.pr ? { pr: same.pr } : {}),
            },
          };
        return {
          done: null,
          base,
          cleanup,
          storage,
          recovery,
        };
      });
      if (pre.done) return pre.done;

      const rebuiltDir = join(work, "rebuilt");
      const rebuiltCar = join(rebuiltDir, "base.car");
      type Run = <T>(fn: () => Promise<T>) => Promise<T>;
      const here: Run = (fn) => fn();
      const limit: Run = limited ? runPublishLimited : here;
      const outside = (limited && pre.cleanup && deps.outsidePublish) || here;
      return limit(() => {
        // From when the catalog names it as the newest CAR.
        let newestBuild: SharedPublishBuild | undefined;
        const build = async (catalog: SharedPublisherCatalog) => {
          let meta = catalog.readMeta();
          let summary = await catalog.computeSnapshotSummary();
          const builds = catalog.carBuilds(
            identity && JSON.stringify([publish.atlasRepo, ctx.key, identity]),
          );
          let { base } = pre;
          const { cleanup, storage, recovery } = pre;
          const page = await atlasPage(
            atlas,
            assignment,
            atlasPath,
            catalog,
            meta.last?.cid,
          );
          const publishedCid = listedCar(catalog, page, gKey);
          // Other builds can take hours, and the settings can change meanwhile.
          await verifyBeforeSideEffect(assignment, !effectiveDryRun);

          // If a prior proposal already merged on Atlas, promote its exact
          // snapshot into published before building the next CAR. An open one
          // can merge at any time while this group waits for its turn.
          let reconciledMerged:
            | { last?: SharedPublishLast; publishedSlots: number }
            | undefined =
            // This step noted the merge before, but did not get to its end.
            s.pending && !meta.pending
              ? {
                  last: meta.last,
                  publishedSlots: catalog.publishedSlotsCount(),
                }
              : undefined;
          if (
            !effectiveDryRun &&
            publishedCid &&
            publishedCid !== meta.last?.cid &&
            (publishedCid === meta.pending?.cid ||
              catalog.readAttempt(publishedCid))
          ) {
            reconciledMerged =
              publishedCid === meta.pending?.cid
                ? await catalog.promotePendingToPublished(now)
                : await catalog.promoteAttemptToPublished(
                    publishedCid,
                    now,
                    meta.pending?.pr,
                  );
            meta = catalog.readMeta();
            summary = await catalog.computeSnapshotSummary();
            if (
              !summary.changedCount &&
              meta.last?.snapshotHash === summary.snapshotHash
            ) {
              return {
                ok: true as const,
                action: "recovered-published" as const,
                records: summary.totalRecords,
                publishedSlots: reconciledMerged.publishedSlots,
                snapshotHash: summary.snapshotHash,
                cid: meta.last.cid,
                pr: meta.last.pr,
                last: meta.last,
              };
            }
          }

          const foreign =
            publishedCid && !catalog.hasCid(publishedCid) ? publishedCid : null;
          const replaced =
            foreign !== null &&
            replacesForeignCid(live, foreign, effectiveDryRun);

          const newest = catalog.newestCar();
          // A CID that this node uploaded once can still be from before the
          // newest CAR and its predecessors.
          if (
            newest &&
            publishedCid &&
            !replaced &&
            ![
              newest.cid,
              newest.atlasCid,
              meta.pending?.cid,
              meta.last?.cid,
            ].includes(publishedCid) &&
            !live.publish.verificationId
          )
            throw new Blocked(
              `Atlas now has a ${gKey} group (${publishedCid}) whose records are not in this node's newest CAR ${newest.cid}. Publishing it would drop them.`,
            );

          const { cli, version } = await resolveCli();
          const pinned = keepFree(groupCli(cli, plan, gKey, catalog), storage);
          if (identity && meta.last && publishedCid !== meta.last.cid)
            throw new Blocked("Atlas no longer references the confirmed CAR");
          // On an authorized takeover the live Atlas root is the only baseline.
          // Subset verification has its own isolated record set.
          const baseCid =
            meta.last?.cid ??
            (!verificationSubset && !replaced ? publishedCid : undefined);
          const out = join(work, "out");
          const previous = s.lastBuild;
          const freeFailedBuild = async (
            ...modes: ("published" | "changes" | "effective")[]
          ) => {
            if (
              identity &&
              cleanup &&
              previous &&
              previous.pinCursor <= s.pinCursor &&
              previous.configCommit === plan.configCommit &&
              previous.cid !== publishedCid &&
              previous.cid !== meta.pending?.cid &&
              !catalog.readAttempt(previous.cid) &&
              (s.buildBase === undefined
                ? !!meta.last
                : s.buildBase === (publishedCid ?? null))
            ) {
              // A retry may have ingested new slots or replacements. Check that
              // projecting today's slots back to the old cursor gives the exact
              // build, including any inherited records. No old ZIPs are needed.
              type Prior = { workId: string; sha256: string; bytes: number };
              const prior = new Map<string, Prior | undefined>();
              const listed = outputsOf(publicationGroup, plan.configCommit);
              for (
                let from = previous.pinCursor;
                from < s.pinCursor;
                from += INGEST_PAGE_SIZE
              ) {
                const db = listDb();
                for (const entry of readOutputs(
                  listDb,
                  county,
                  publicationGroup,
                  plan.configCommit,
                  from,
                  Math.min(from + INGEST_PAGE_SIZE, s.pinCursor),
                )) {
                  if (
                    prior.has(entry.slotId) ||
                    !isPlannedProducer(plan, publicationGroup, entry.producer)
                  )
                    continue;
                  prior.set(
                    entry.slotId,
                    db.get<Prior>(sql`
                    SELECT work_id AS workId, sha256, bytes
                    FROM ${publications} INDEXED BY publications_slot
                    WHERE ${listed} AND ${eq(publications.slotId, entry.slotId)}
                      AND ${lt(publications.position, previous.pinCursor)}
                    ORDER BY position DESC LIMIT 1`),
                  );
                }
                await breathe();
              }
              const covered = prior.size
                ? await catalog.computeSnapshotSummary(false, prior)
                : summary;
              if (covered.snapshotHash === previous.snapshotHash)
                await discardFailedBuild(
                  work,
                  recovery.previousOutput,
                  previous.cid,
                  async () => {
                    for (const mode of modes) {
                      await catalog.forEachSlot(
                        async (_, entry) => {
                          verifySlotBinding(ctx.key, entry, county);
                          await deps.artifacts.verifyArchive(entry.archive);
                        },
                        mode,
                        MATERIALIZE_CONCURRENCY,
                      );
                      await catalog.forEachLegacyRecord(
                        async (name, rec) => {
                          const zip = await inspectLegacyZip(
                            join(work, "legacy-validated", name),
                          );
                          if (
                            zip.sha256 !== rec.sha256 ||
                            zip.bytes !== rec.bytes
                          )
                            throw new Blocked(
                              "Adopted legacy archive corrupted: " + name,
                            );
                        },
                        mode,
                        MATERIALIZE_CONCURRENCY,
                      );
                    }
                    await checkCleanup(assignment);
                  },
                );
            }
          };
          // With "unchanged" it adds those that are still there.
          const listZips = async (list: string, mode: InputMode) => {
            const { added, missing } = await catalog.gatherZips({
              ...zipsOf(assignment, ctx.key),
              list,
              mode,
              leave: left,
              // These are deleted once they are in a CAR.
              verify: Boolean(identity),
              skipDamaged: first,
            });
            if (mode === "unchanged") rechecked += added;
            for (const id of missing) unproven.add(id);
          };

          // Older nodes published full builds and kept no CAR. Repeat that
          // build, so the changes apply to it as to a downloaded copy. Its
          // root can differ from Atlas's if the CLI or a schema has changed.
          const rebuildPublished = async (last: SharedPublishLast) => {
            const published = await catalog.computeSnapshotSummary(true);
            const adoptedFrom = meta.legacyAdoption?.adopted?.sourceWorkDir;
            if (
              !builds.isFull(last.cid) ||
              published.snapshotHash !== last.snapshotHash ||
              // Adoption left out the loans of publish/<county> whose last
              // transform failed, although this CAR may contain them.
              (!last.configCommit &&
                adoptedFrom &&
                basename(dirname(adoptedFrom)) === "publish")
            )
              return;
            try {
              // The rebuilt CAR is temporary. Verify both inputs, including
              // published keys hidden by staged replacements, before unlinking.
              await freeFailedBuild("published", "changes");
            } catch (error) {
              if (
                error instanceof Blocked ||
                error instanceof MissingArtifact ||
                error instanceof ArtifactIntegrityError
              )
                return;
              throw error;
            }
            // Left over from an earlier build, whose space this one needs.
            await rm(rebuiltDir, { recursive: true, force: true });
            await mkdir(rebuiltDir);
            const list = join(rebuiltDir, "inputs.tsv");
            try {
              await listZips(list, "published");
            } catch (error) {
              // Without every published record there is nothing to rebuild.
              if (
                error instanceof Blocked ||
                error instanceof MissingArtifact ||
                error instanceof ArtifactIntegrityError
              )
                return;
              throw error;
            }
            const { ok, report } = await pinned([
              "hash",
              "--input-list",
              list,
              "--no-output-zip",
              "--output-csv",
              join(rebuiltDir, "hash.csv"),
              "--output-car",
              rebuiltCar,
            ]);
            const built = report as {
              car?: { root?: string };
              properties?: number;
              packed?: number;
            } | null;
            const cid = built?.car?.root;
            if (!ok || !cid)
              throw Error(
                "Rebuilding the published CAR failed: " + short(report),
              );
            const records = built.packed ?? 0;
            if (
              built.properties !== published.totalRecords ||
              records < published.totalRecords
            )
              throw new Blocked(
                `Rebuilding the published CAR took ${records} of ${published.totalRecords} records; nothing was published`,
              );
            return {
              cid,
              path: rebuiltCar,
              rebuilt: { records, changes: summary.changedCount },
            };
          };
          const changes = await catalog.changedInputs();
          // Up to v0.1.281 a CAR could lack a change that its snapshot names.
          // The ZIPs that are left of it are therefore built in once more.
          const unproved =
            !newest && meta.last && builds.isUnchecked(meta.last);
          // The same goes for a first build with a record key and no new ZIPs.
          // It only frees space: the published CAR has all records.
          const first =
            identity &&
            !newest &&
            !changes &&
            meta.last?.snapshotHash === summary.snapshotHash &&
            builds.isFull(meta.last.cid);
          const unchecked = unproved || first;
          const noBuild = (cid: string) => ({
            ok: true as const,
            action: "unchanged" as const,
            records: summary.totalRecords,
            snapshotHash: summary.snapshotHash,
            cid,
            pending: undefined as SharedPublishPending | undefined,
          });
          const recheck = unchecked && cleanup;
          let rechecked = 0;
          // Nothing proves that the CAR has these, so their ZIPs stay.
          const unproven = new Set<string>();
          // The new ZIPs that are too much for this build. The next one takes them.
          let left: ReadonlySet<string> = new Set();
          // Its upload has started, so that file goes out as it is. Records
          // that came later wait for the next version.
          const waiting =
            newest &&
            (!changes || newest.uploadStarted) &&
            !effectiveDryRun &&
            newest.cid !== (meta.pending ?? meta.last)?.cid
              ? catalog.readAttempt(newest.cid)
              : null;
          const resend = newest && (waiting || !changes);
          if (waiting)
            summary = {
              ...summary,
              snapshotHash: waiting.snapshotHash,
              totalRecords: waiting.slotCount,
              changedCount: waiting.changedCount,
            };
          // From the first such build on, the newest CAR replaces its ZIPs. An
          // open proposal or a lost reply can have a record that this build
          // lacks, so the first one waits until those are settled.
          let adopt = Boolean(newest) && !effectiveDryRun;
          let published = 0;
          if (
            identity &&
            cleanup &&
            !newest &&
            !meta.pending &&
            !builds.attempts().length
          ) {
            const merged = await catalog.computeSnapshotSummary(true);
            // With record keys, several outputs can share one record.
            if (meta.last && builds.isFull(meta.last.cid))
              published = merged.totalRecords;
            adopt =
              !meta.last || meta.last.snapshotHash === merged.snapshotHash;
          }
          const startCid = newest?.cid ?? (identity ? baseCid : undefined);
          if (startCid && base?.cid !== startCid) {
            // An unpacked base would need the space of a second full CAR. Only
            // for the newest CAR is the number of records known without it.
            const path =
              (newest && !resend
                ? await packedBaseline(work, startCid, pinned)
                : null) ??
              (await localBaseline(work, startCid, pinned, recovery));
            if (!path && newest && !catalog.hasCid(startCid))
              throw new Blocked(
                `The newest CAR cars/${startCid}.car is missing or damaged and was never uploaded. Restore it from a backup; it has records that are nowhere else.`,
              );
            const rebuilt =
              !path && !newest && meta.last
                ? await rebuildPublished(meta.last)
                : undefined;
            // That is no reason to download a CAR, which can take much space.
            if (!path && !rebuilt && first) return noBuild(startCid);
            // Atlas has the packages, not the CAR they were read from.
            const own = catalog.packagedAs(startCid);
            if (!path && !rebuilt && (own || isRawCid(startCid)))
              throw new Blocked(
                own
                  ? `cars/${startCid}.car is missing or damaged. Atlas has it as packages by year, and this node cannot join those. Restore the file from a backup.`
                  : `Atlas has the ${gKey} group of another publisher as packages by year, and this node cannot join those to build on them. publish.replaceGroups can replace the group (${startCid}) without its records.`,
              );
            base = rebuilt ?? {
              cid: startCid,
              path:
                path ??
                (await downloadBaseline(
                  work,
                  startCid,
                  pinned,
                  publish.carBaseline?.gateway,
                  recovery,
                )),
            };
          }
          const mode = base ? "changes" : "effective";
          // With a newest CAR, out/ has nothing that is needed again.
          if (newest) await rm(out, { recursive: true, force: true });
          else if (!base?.rebuilt) await freeFailedBuild(mode);
          const target = {
            cli: pinned,
            outDir: out,
            state: county.state,
            county: county.county,
            fips: county.fips,
            groupKey: gKey,
            page,
          };
          if (identity) {
            const protectedCids = new Set(builds.attempts());
            if (meta.pending) protectedCids.add(meta.pending.cid);
            if (publishedCid) protectedCids.add(publishedCid);
            if (previous) protectedCids.add(previous.cid);
            await protectOutput(
              work,
              recovery.previousOutput,
              protectedCids,
              pinned,
            );
          }
          await rm(out, { recursive: true, force: true });
          await mkdir(out, { recursive: true });
          const runBuild = async () => {
            if (resend) {
              await link(base!.path, recovery.previousOutput);
              return {
                car: recovery.previousOutput,
                cid: newest.cid,
                records: newest.records,
                delta: undefined,
              };
            }
            // Only if this CAR replaces its ZIPs does a part free their space.
            if (inParts && adopt && cleanup && !recheck && !base?.rebuilt)
              left = await catalog.worksBeyond(
                await buildInputBytes(
                  work,
                  recovery.minFreeBytes,
                  (await deps.load()).buildInputGB,
                ),
                mode,
                await repeatedDocuments(listDb(), publicationGroup),
              );
            const list = join(out, "inputs.tsv");
            await listZips(list, mode);
            if (recheck) await listZips(list, "unchanged");
            if (first && !rechecked) return null;

            return buildGroupCar({
              incremental: identity
                ? {
                    identity,
                    base,
                    inputs: base?.rebuilt ?? {
                      records: base
                        ? Math.max(
                            newest?.records ?? recordsIn(base.cid),
                            published,
                          )
                        : 0,
                      changes: changes - left.size + rechecked,
                    },
                    manifest: plan.rankedGroups?.includes(publicationGroup)
                      ? {
                          county: plan.scriptCounty,
                          group: publicationGroup,
                        }
                      : undefined,
                  }
                : undefined,
              ...target,
              list,
            });
          };
          const clearIfFull = async (error: unknown) => {
            // Until the next run its files would only take more space. The
            // CARs that count are in cars/ by now.
            if (error instanceof NoSpace) await removeTree(out).catch(() => {});
            throw error;
          };
          const built = await runBuild().catch(clearIfFull);
          if (!built) return noBuild(baseCid!);
          const { car, records, delta } = built;
          const exportTables = () =>
            exportGroupCar({
              ...target,
              car,
              cid: built.cid,
              byYear: PACKAGE_FIELDS[gKey],
            }).catch(clearIfFull);
          // Tables take time and space, so if the CAR replaces its ZIPs, those
          // are deleted before. After a stop in between, the next run makes the
          // tables from the newest CAR.
          let exported = adopt ? undefined : await exportTables();
          const cid = exported?.cid ?? built.cid!;
          // New versions of an output are normal. But if two outputs share a
          // record with different facts, the later one replaces it here too.
          if (delta?.updated && base && base.cid !== publishedCid)
            console.log(
              `[publish] ${ctx.key}: ${delta.updated} records of an unpublished CAR were replaced`,
            );
          // Only after the build has accounted for every record: the next pass
          // takes a cached CAR as it is.
          if (base?.rebuilt && base.cid === baseCid)
            await cacheCandidate(work, base.path, baseCid, pinned);
          if (identity && !effectiveDryRun && !resend) {
            await cacheCandidate(work, car, cid, "validated-build");
            await builds.record(
              cid,
              summary.snapshotHash,
              // After a recheck, only the newest CAR says which ZIPs may go.
              !left.size && (!unchecked || (!!recheck && !adopt)),
              !unchecked,
            );
          }
          // An older file does not have everything up to the cursor.
          const pinCursor = waiting && changes ? 0 : meta.pinCursor;
          // Takes longer than the build itself and needs hardly any CPU.
          await outside(async () => {
            if (adopt) {
              // The order matters: the CAR is on disk, then the catalog names it
              // as the original, and only then its ZIPs and older CARs go.
              if (!resend) {
                // The new version of a slot does not prove that the CAR has the
                // old one.
                if (recheck)
                  await catalog.forEachSlot(async (_, { workId }) => {
                    unproven.add(workId);
                  }, "replaced");
                // Its attempt can have records of an earlier configuration too.
                const totalRecords = await catalog.commitNewestCar(
                  {
                    cid,
                    records: records!,
                    // Without its records, only the named CID may be replaced.
                    atlasCid: replaced ? null : (publishedCid ?? null),
                  },
                  {
                    // A part is no snapshot of the catalog.
                    snapshotHash: left.size ? cid : summary.snapshotHash,
                    configCommit: plan.configCommit,
                    slotCount: left.size ? null : summary.totalRecords,
                    changedCount: summary.changedCount - left.size,
                  },
                  now,
                  left,
                  unproven,
                );
                summary = { ...summary, totalRecords };
              }
              newestBuild = {
                cid,
                // Like a part: a dry run takes a snapshot for one with tables.
                snapshotHash: cid,
                slots: summary.totalRecords,
                records,
                at: now,
                configCommit: plan.configCommit,
                pinCursor,
              };
              if (cleanup)
                await reclaim(
                  catalog,
                  assignment,
                  work,
                  ctx.key,
                  now,
                  async () => true,
                );
            }
          }, !exported && !left.size);
          if (left.size)
            return {
              ok: true as const,
              action: "part" as const,
              carRecords: records,
              records: summary.totalRecords,
              snapshotHash: cid,
              cid,
              cliVersion: version,
            };
          exported ??= await exportTables();
          const { tablesDir, updated, entry, packages } = exported;
          const producers = [...(plan.publications[publicationGroup] ?? [])]
            .sort()
            .map((tid) => `${plan.transforms[tid]?.dataset}/${tid}`)
            .join(", ");
          const { title, body } = formatGroupPr({
            state: county.state,
            county: county.county,
            fips: county.fips,
            dataGroup: publicationGroup,
            groupKey: gKey,
            sourceLabel: verificationSubset
              ? "verification subset (partial county coverage)"
              : "shared-input outputs",
            entry,
            packages,
            totalRecords: records ?? summary.totalRecords,
            // Not for a CAR that started from an unpublished one.
            deltaNote:
              delta && (!base || base.rebuilt || base.cid === publishedCid)
                ? `${delta.added} added, ${delta.updated} updated, ${delta.unchanged + delta.preserved} unchanged`
                : `${summary.changedCount} added or updated`,
            previousCid:
              meta.last && (catalog.packagedAs(meta.last.cid) ?? meta.last.cid),
            foreignCid: foreign,
            metaRows: [
              ["config commit", scriptsOf(plan)],
              ["producers", producers],
            ],
            cliVersion: version,
            dryRun: effectiveDryRun,
          });
          await writeFile(join(out, "pr.md"), `# ${title}\n\n${body}\n`);

          if (effectiveDryRun)
            return {
              ok: true as const,
              action: "dry-run" as const,
              carRecords: records,
              records: summary.totalRecords,
              snapshotHash: summary.snapshotHash,
              cid,
              pinCursor,
              cliVersion: version,
            };

          if (
            meta.pending
              ? meta.pending.cid === cid
              : !foreign && publishedCid === cid
          )
            return {
              ...(await settle(catalog, cid, summary, records)),
              cliVersion: version,
            };

          // Before anything can merge, or the group would look foreign.
          if (packages)
            await catalog.insertPackaged(entry.cid, cid, packages, now);
          return {
            ok: true as const,
            action: "ready-to-upload" as const,
            packages,
            carRecords: records,
            records: summary.totalRecords,
            changedCount: summary.changedCount,
            snapshotHash: summary.snapshotHash,
            cid,
            foreign,
            car,
            newest: adopt,
            builtAt: Date.now(),
            pinCursor,
            tablesDir,
            atlasPath,
            updatedContent: JSON.stringify(updated, null, 2) + "\n",
            title,
            body,
            cliVersion: version,
            reconciled: reconciledMerged,
            expectedAtlasCid: publishedCid,
            expectedListed: page?.groups?.[gKey]?.cid,
          };
        };
        return openCatalog(expectedProgress(s), (catalog) =>
          build(catalog)
            .catch((e) => {
              throw newestBuild && !deps.stopping?.aborted
                ? new StoppedAfterBuild(e, newestBuild)
                : e;
            })
            .finally(() =>
              rm(rebuiltDir, { recursive: true, force: true }).catch(() => {}),
            ),
        );
      });
    };
    const buildStep = await step("build-snapshot", () => buildSnapshot());

    const at = await ctx.date.now();
    if (!buildStep.ok)
      return recordFailure(ctx, s, assignment, buildStep, at, {
        updateAttempt: true,
        scheduleRetry: true,
      });

    if ("cliVersion" in buildStep && buildStep.cliVersion)
      s.cliVersion = buildStep.cliVersion;

    const buildProof = (b: {
      carRecords?: number;
      snapshotHash: string;
      cid: string;
      records: number;
      pinCursor?: number;
    }): SharedPublishBuild => ({
      snapshotHash: b.snapshotHash,
      cid: b.cid,
      slots: b.records,
      records:
        b.carRecords ??
        (s.lastBuild?.cid === b.cid ? s.lastBuild.records : undefined),
      at,
      configCommit: plan.configCommit,
      pinCursor: b.pinCursor ?? s.pinCursor,
    });

    type Build = Awaited<ReturnType<typeof buildSnapshot>>;
    type ReadyBuild = Extract<Build, { action: "ready-to-upload" }>;
    // The next pass goes on right away, without reading new outputs.
    const goOn = (doneAt: number) => {
      s.inFlightIngest = {
        configCommit: plan.configCommit,
        targetOffset: s.pinCursor,
        reason,
      };
      s.stage = "idle";
      s.updatedAt = doneAt;
      ctx.set("status", s);
      return { status: publicStatus(s), again: true };
    };
    // A build notes a merge only when no proposal is left open.
    const noteMerge = (merged: {
      last?: SharedPublishLast;
      publishedSlots: number;
    }) => {
      s.last = merged.last ?? s.last;
      s.counts.publishedSlots = merged.publishedSlots;
      delete s.pending;
      s.counts.pendingSlots = 0;
    };
    const finishWithoutUpload = (build: Exclude<Build, ReadyBuild>) => {
      if (build.action !== "empty" && "cid" in build && build.cid)
        s.lastBuild = buildProof(build);
      // Only the last CAR, with all new records, is uploaded.
      if (build.action === "part") return goOn(at);
      if (build.action === "recovered-published") {
        noteMerge(build);
        return succeed(ctx, s, "unchanged", at);
      }
      if ("pending" in build && build.pending) {
        s.pending = build.pending;
        s.counts.pendingSlots = build.pending.slotCount;
      }
      return succeed(ctx, s, build.action, at);
    };
    if (buildStep.action !== "ready-to-upload")
      return finishWithoutUpload(buildStep);

    const saveBuild = (build: ReadyBuild) => {
      if (build.reconciled) noteMerge(build.reconciled);
      s.lastBuild = buildProof(build);
      s.buildBase = build.expectedAtlasCid ?? null;
    };
    saveBuild(buildStep);
    delete s.lastUpload;
    ctx.set("status", s);

    const refenceLive = async (label: string) => {
      const check = await fence(ctx, fips, gKey, label, {
        expectedOwner: assignment.config.owner,
        expectedGeneration: assignment.config.generation,
        expectedConfigCommit: plan.configCommit,
      });
      if (
        !check.ok ||
        check.assignment.publish.dryRun ||
        check.assignment.publish.verificationId !== publish.verificationId
      ) {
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
    const uploadStep = await step("upload-artifacts", () => {
      // Only a CAR in the catalog can go again without its build.
      if (buildStep.newest) deps.atWork?.set(ctx.key, Infinity);
      return runUploadLimited(buildStep.car, async () => {
        deps.atWork?.set(ctx.key, 0);
        // After a restart the files in out/ may belong to another build.
        const filesReady = call.steps.has("build-snapshot");
        let update: Build | undefined;
        // A waiting CAR also takes outputs that came after the ingest above.
        let progress:
          | { pinCursor: number; ingestedWorks: number; activeSlots: number }
          | undefined;
        try {
          if (buildStep.newest) {
            const waited =
              !deps.updating?.() &&
              Date.now() - buildStep.builtAt >= UPDATE_WAITING_MS;
            const mayBuild = await openCatalog(
              expectedProgress(s),
              async (catalog) => {
                // A file whose upload failed before goes out as it is.
                const update = waited && !catalog.newestCar()?.uploadStarted;
                if (update) {
                  const total = await countKeptOutputs(
                    listDb,
                    plan,
                    publicationGroup,
                    catalog,
                  );
                  verifiedPrefix = true;
                  for (let at = catalog.readMeta().pinCursor; at < total;) {
                    at = (await ingest(catalog, at, total)).nextCursor;
                  }
                }
                const { pinCursor, ingestedWorks, activeSlots } =
                  catalog.readMeta();
                progress = { pinCursor, ingestedWorks, activeSlots };
                return (
                  (update || !filesReady) && (await catalog.changedInputs()) > 0
                );
              },
            );
            // ponytail: the lane stands still while this builds. Let the next
            // in line build during the upload before it if that costs too much.
            // Not in parts: with more to come each time it would never go out.
            if (mayBuild) update = await buildSnapshot(true, false);
            // With nothing new it only exports the tables of the finished CAR
            // again. That needs no place among the builds, which can be taken
            // for an hour.
            else if (!filesReady) update = await buildSnapshot(false);
          }
          const ready = update ?? buildStep;
          if (ready.action !== "ready-to-upload")
            return { ok: true as const, mined: undefined, update, progress };
          return await openCatalog(expectedProgress(s), async (catalog) => {
            const { cli } = await resolveCli();
            await uploadGroupArtifacts({
              context: county.county + "." + gKey,
              cli: pinnedCli(cli, scriptsOf(plan)),
              car: ready.car,
              tablesDir: ready.tablesDir,
              outDir: join(work, "out"),
              packages: ready.packages && {
                field: PACKAGE_FIELDS[gKey]!,
                roots: Object.fromEntries(
                  Object.entries(ready.packages).map(([name, { root }]) => [
                    name,
                    root,
                  ]),
                ),
                missing: catalog.missingYears(),
                reserveGB: publicationStorage(
                  garbageCollectionConfig(await deps.load()),
                ).reserveGB,
                has: (root) => catalog.hasCid(root),
                sent: (root) => catalog.insertCid(root),
              },
              beforeUpload: async () => {
                await verifyBeforeSideEffect(assignment, true, ready.foreign);
                if (!ready.newest) return;
                // The tables come second, when the CAR is there.
                const again =
                  catalog.hasCid(ready.cid) ||
                  catalog.newestCar()?.uploadStarted;
                deps.atWork?.set(ctx.key, again ? 0 : Date.now() + MAY_CUT_MS);
                await catalog.startUpload(ready.cid);
                await verifyBeforeSideEffect(assignment, true, ready.foreign);
              },
            });
            await catalog.insertCid(ready.cid);
            return {
              ok: true as const,
              mined: ready.newest
                ? catalog.minedInAttempt(ready.cid)
                : (await catalog.minedCounts()).records,
              update,
              progress,
            };
          });
        } catch (e) {
          if (!progress || deps.stopping?.aborted) throw e;
          return { ...classifyStepError(e), update, progress };
        }
      });
    });
    const { update, progress } =
      "progress" in uploadStep ? uploadStep : { update: undefined };
    if (progress) {
      const { pinCursor, ...counts } = progress;
      s.pinCursor = pinCursor;
      Object.assign(s.counts, counts);
    }
    const ready = update ?? buildStep;
    if (update?.action === "ready-to-upload") saveBuild(update);

    if (!uploadStep.ok)
      return recordFailure(
        ctx,
        s,
        assignment,
        uploadStep,
        await ctx.date.now(),
        { updateAttempt: true, scheduleRetry: true },
      );

    if (ready.action !== "ready-to-upload") return finishWithoutUpload(ready);
    s.counts.uploadedSlots = ready.records;
    s.lastUpload = {
      snapshotHash: ready.snapshotHash,
      cid: ready.cid,
      slots: ready.records,
      minedRecords: uploadStep.mined,
    };
    ctx.set("status", s);

    // Step 6: Re-fence before Atlas PR proposal.
    const abortedPrePropose = await refenceLive("pre-propose");
    if (abortedPrePropose) return abortedPrePropose;

    const proposeStep = await step("propose-pr", async () => {
      const atlas = getAtlas(publish, false);
      if (!atlas.propose)
        throw new Blocked("Publishing needs a GitHub Atlas client");

      // Record durable attempt snapshot before calling atlas.propose (and check for concurrent PR resolution).
      const preCheck = await openCatalog(
        expectedProgress(s, { allowClearedPending: true }),
        async (catalog) => {
          const prevPending = catalog.readMeta().pending;
          if (prevPending && atlas.status) {
            const prevStatus = await atlas.status(
              publish.atlasRepo,
              prevPending.pr,
            );
            if (prevStatus !== "open") {
              const reconciled = await reconcilePendingOnCatalog(
                catalog,
                atlas,
                assignment,
                atlasPath,
                now,
                prevStatus,
                prevPending,
              );
              return { kind: "reconciled" as const, ...reconciled };
            }
          }
          const recorded = catalog.readAttempt(ready.cid)?.snapshotHash;
          if (ready.newest && recorded === ready.snapshotHash)
            return { kind: "ready" as const, prevPending };
          const current = await catalog.computeSnapshotSummary();
          if (current.snapshotHash !== ready.snapshotHash)
            throw Error("Catalog snapshot changed before proposal; retrying");
          await catalog.recordAttemptFromEffective(
            {
              cid: ready.cid,
              snapshotHash: ready.snapshotHash,
              configCommit: plan.configCommit,
              slotCount: ready.records,
              changedCount: ready.changedCount,
            },
            now,
          );
          return { kind: "ready" as const, prevPending };
        },
      );

      if (preCheck.kind === "reconciled") {
        const { kind: action, ...result } = preCheck;
        return { ok: true as const, action, ...result };
      }

      // The proposal replaces what is there now, so no cached copy will do.
      const current = await atlas.page(publish.atlasRepo, atlasPath, true);
      if (
        current?.groups?.[gKey]?.cid !==
        (ready.expectedListed ?? ready.expectedAtlasCid)
      )
        throw new Blocked(
          "Atlas baseline changed during upload; rebuild before proposing",
        );
      await verifyBeforeSideEffect(assignment, true, ready.foreign);
      const pr = await atlas.propose({
        repo: publish.atlasRepo,
        branch: `mining-node/${gKey}-${county.state.toLowerCase()}-${county.county}`,
        path: ready.atlasPath,
        group: gKey,
        replaces: ready.foreign ?? undefined,
        content: ready.updatedContent,
        title: ready.title,
        body: ready.body,
      });

      return openCatalog(
        expectedProgress(s, { allowClearedPending: true }),
        async (catalog) => {
          if (
            preCheck.prevPending &&
            pr !== preCheck.prevPending.pr &&
            atlas.status
          ) {
            const prevStatus = await atlas.status(
              publish.atlasRepo,
              preCheck.prevPending.pr,
            );
            if (prevStatus === "merged") {
              await reconcilePendingOnCatalog(
                catalog,
                atlas,
                assignment,
                atlasPath,
                now,
                "merged",
                preCheck.prevPending,
                { keepAttemptCid: ready.cid },
              );
            }
          }
          const pending = await catalog.commitAttemptToPending(
            ready.cid,
            pr,
            now,
          );
          const meta = catalog.readMeta();
          // The upload step may be replayed up to this point. Tables can
          // be regenerated from the CAR once the proposal is durable.
          if (!publish.verificationId) {
            const gc = (await deps.load()).garbageCollection;
            if (publicationStorage(gc).cleanBuildFiles)
              await rm(ready.tablesDir, {
                recursive: true,
                force: true,
              }).catch(() => {});
          }
          return {
            ok: true as const,
            action: "proposed" as const,
            pending,
            last: meta.last,
            publishedSlots: catalog.publishedSlotsCount(),
          };
        },
      );
    });

    const doneAt = await ctx.date.now();
    if (!proposeStep.ok)
      return recordFailure(ctx, s, assignment, proposeStep, doneAt, {
        updateAttempt: true,
        scheduleRetry: true,
      });

    if (proposeStep.action === "reconciled") {
      delete s.pending;
      delete s.lastUpload;
      s.counts.pendingSlots = 0;
      s.counts.activeSlots = proposeStep.activeSlots ?? s.counts.activeSlots;
      if (proposeStep.outcome === "merged" && proposeStep.last) {
        s.last = proposeStep.last;
        s.counts.publishedSlots =
          proposeStep.publishedSlots ?? s.counts.publishedSlots;
      }
      return goOn(doneAt);
    }

    if (proposeStep.last) {
      s.last = proposeStep.last;
      s.counts.publishedSlots = proposeStep.publishedSlots;
    }
    s.pending = { ...proposeStep.pending, proposedAt: doneAt };
    s.counts.pendingSlots = ready.records;
    return succeed(ctx, s, "published", doneAt);
  }

  async function readCatalog<T>(
    key: string,
    s: PublisherState | null,
    fn: (catalog: SharedPublisherCatalog) => T | Promise<T>,
  ): Promise<T | undefined> {
    const { fips, groupKey: gKey } = parseKey(key);
    const catalog = await SharedPublisherCatalog.open(
      workDirFor(deps.root, fips, gKey),
      {
        createIfMissing: false,
        expected: s
          ? expectedProgress(s, { allowClearedPending: true })
          : undefined,
      },
    );
    try {
      return catalog ? await fn(catalog) : undefined;
    } finally {
      await catalog?.close();
    }
  }

  const self = r.object({
    name: "SharedPublisher",
    options: publishTimeouts,
    handlers: {
      status: r.handlers.object.shared(
        async (
          ctx: r.ObjectSharedContext,
        ): Promise<SharedPublisherStatus | null> => {
          const s = await ctx.get<PublisherState>("status");
          if (!s) return null;
          const mined = await ctx.run("count-mined", async () => {
            try {
              const { fips, groupKey: gKey } = parseKey(ctx.key);
              return await countMined(
                workDirFor(deps.root, fips, gKey),
                expectedProgress(s, { allowClearedPending: true }),
              );
            } catch (e) {
              console.warn("Cannot read the catalog of", ctx.key, String(e));
              return undefined;
            }
          });
          return { ...publicStatus(s), mined };
        },
      ),
      listRetainedWorks: r.handlers.object.shared(
        async (
          ctx: r.ObjectSharedContext,
          input?: { offset?: number; limit?: number },
        ): Promise<RetainedWorksPage> => {
          const { start, count } = clampPage(input?.offset, input?.limit);
          const s = await ctx.get<PublisherState>("status");
          return ctx.run("list-retained-works", async () => {
            try {
              const page = await readCatalog(ctx.key, s, (c) =>
                c.listRetainedWorks(start, count),
              );
              return page ?? { items: [], nextOffset: null, total: 0 };
            } catch (e) {
              if (e instanceof Blocked) throw new r.TerminalError(e.message);
              throw e;
            }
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
            deps.atWork?.delete(ctx.key);
            if (input?.fromFleet || again)
              deps.done?.(ctx, { pubKey: ctx.key, again });
          }
        },
      ),
      compact: r.handlers.object.exclusive(
        { ingressPrivate: true },
        async (
          ctx: r.ObjectContext,
          input: SharedCompactInput,
        ): Promise<void> => {
          try {
            await compactGroup(ctx, input ?? {});
          } finally {
            deps.atWork?.delete(ctx.key);
            if (input?.fromFleet)
              deps.compactDone?.(ctx, { pubKey: ctx.key, lease: input.lease });
          }
        },
      ),
      run: r.handlers.object.exclusive(
        async (
          ctx: r.ObjectContext,
          request: { dryRun?: boolean } | null,
        ): Promise<SharedPublisherStatus> => {
          try {
            const result = await execute(
              ctx,
              {},
              { forceDryRun: Boolean(request?.dryRun) },
            );
            if (result.again)
              deps.done?.(ctx, { pubKey: ctx.key, again: true });
            return result.status;
          } finally {
            deps.atWork?.delete(ctx.key);
          }
        },
      ),
    },
  });

  return self;
}
