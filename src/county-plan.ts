import { createHash } from "node:crypto";
import { join, resolve as resolvePath } from "node:path";
import { z } from "zod";
import {
  isSharedInputCounty,
  resolveSourceConfig,
  type Config,
  type PacingPolicy,
  type ResolvedSourceConfig,
  type SharedInputCountyConfig,
} from "./config.ts";
import { localCdpUrl, readList } from "./cli-prepare.ts";
import { canonicalCounty, resolveCounty, resolveStateCounty } from "./fips.ts";
import { short, type Cli } from "./mortgage-publish.ts";

export const FULL_COMMIT_SHA = /^[0-9a-f]{40}$/;
const LOGICAL_ID = /^[a-z][a-z0-9_-]{0,63}$/;
const FQDN_HOST =
  /^(?=.{4,253}$)(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z][a-z0-9-]{0,61}[a-z0-9]$/;

export type SourceMode = "direct" | "list" | "bulk";

export type PlannedSource = {
  mode: SourceMode;
  host: string;
};

export type PlannedDataset = {
  sources: string[];
  assemble?: string;
};

export type PlannedTransform = {
  dataset: string;
};

export type CountyPlan = {
  version: 1;
  configCommit: string;
  state: string;
  county: string;
  scriptCounty: string;
  fips: string;
  dataGroups: string[];
  sources: Record<string, PlannedSource>;
  datasets: Record<string, PlannedDataset>;
  transforms: Record<string, PlannedTransform>;
  publications: Record<string, string[]>;
};

export type PinnedCountyPlan = {
  plan: CountyPlan;
  fingerprint: string;
};

/** 3.3 / 3.4 integration boundary: one durably staged prepared source record. */
export type AcquiredRecord = {
  county: string;
  canonicalCounty: string;
  state: string;
  fips: string;
  sourceId: string;
  sourceMode: SourceMode;
  configCommit: string;
  runId: string;
  recordIndex: number;
  recordKey: string;
  archivePath: string;
  datasets: string[];
};

/** 3.3 / 3.4 / 3.5 integration hooks invoked by SourceWorker after durable staging. */
export type SourceAcquisitionSink = {
  onRecordPrepared?(record: AcquiredRecord): Promise<void>;
  onSourceBatchCompleted?(batch: {
    county: string;
    sourceId: string;
    configCommit: string;
    plan: CountyPlan;
    fetched: number;
  }): Promise<void>;
};

const logicalIdSchema = z.string().regex(LOGICAL_ID);
const sourceSchema = z.strictObject({
  mode: z.enum(["direct", "list", "bulk"]),
  host: z.string().regex(FQDN_HOST),
});
const datasetSchema = z.strictObject({
  sources: z.array(logicalIdSchema).min(1),
  assemble: logicalIdSchema.nullish(),
});
const transformSchema = z.strictObject({
  dataset: logicalIdSchema,
});
const planInputSchema = z.strictObject({
  state: z.string().regex(/^[A-Z]{2}$/),
  county: z.string().min(1),
  data_groups: z.array(z.string().min(1)).min(1),
});
const planEnvelopeSchema = z.object({
  command: z.literal("prepare"),
  operation: z.string().optional(),
  ok: z.boolean().optional(),
  passed: z.boolean().optional(),
  error: z.unknown().optional(),
  error_kind: z.unknown().optional(),
  input: planInputSchema,
  version: z.literal(1),
  config_commit: z.string().regex(FULL_COMMIT_SHA),
  sources: z.record(logicalIdSchema, sourceSchema),
  datasets: z.record(logicalIdSchema, datasetSchema),
  transforms: z.record(logicalIdSchema, transformSchema),
  publications: z.record(z.string().min(1), z.array(logicalIdSchema).min(1)),
});

function hasDuplicates(items: readonly string[]): boolean {
  return new Set(items).size !== items.length;
}

function canonicalGroupKey(name: string): string {
  return name.trim().toLowerCase().replaceAll("_", " ").replace(/\s+/g, " ");
}

export function sourcePaths(root: string, county: string, sourceId: string) {
  return {
    sourceRoot: join(root, "prepare-sources", county, sourceId),
  };
}

export function sourceWorkerKey(county: string, sourceId: string): string {
  return `${county}~${sourceId}`;
}

export function pinnedCli(cli: Cli, configCommit: string): Cli {
  if (!FULL_COMMIT_SHA.test(configCommit))
    throw Error("Invalid pinned config commit: " + configCommit);
  return (args, timeoutMs, env) =>
    cli(args, timeoutMs, {
      ...env,
      ELEPHANT_CLI_CONFIGURATIONS_REF: configCommit,
    });
}

export function planFingerprint(
  name: string,
  c: SharedInputCountyConfig,
): string {
  const canonical = canonicalCounty(name, c);
  return createHash("sha256")
    .update(
      JSON.stringify({
        state: c.state,
        county: canonical.county,
        fips: canonical.fips,
        dataGroups: c.dataGroups,
        generation: c.generation,
      }),
    )
    .digest("hex");
}

export function parseCountyPlan(
  report: unknown,
  name: string,
  c: SharedInputCountyConfig,
): CountyPlan {
  const canonical = canonicalCounty(name, c);
  const parsed = planEnvelopeSchema.safeParse(report);
  if (!parsed.success)
    throw Error("Malformed CLI prepare --plan report: " + parsed.error.message);
  const plan = parsed.data;
  if (plan.ok === false || plan.passed === false)
    throw Error("CLI prepare --plan reported failure");
  if (plan.error !== undefined && plan.error !== null)
    throw Error("CLI prepare --plan returned error: " + short(plan.error));
  if (plan.error_kind !== undefined && plan.error_kind !== null)
    throw Error(
      "CLI prepare --plan returned error_kind: " + short(plan.error_kind),
    );
  if (plan.operation !== undefined && plan.operation !== "plan")
    throw Error("Unexpected CLI prepare operation: " + plan.operation);

  if (plan.input.state !== c.state)
    throw Error(
      `Plan input state ${plan.input.state} does not match configured state ${c.state}`,
    );
  const planCanonical = resolveStateCounty(plan.input.state, plan.input.county);
  if (
    !planCanonical ||
    planCanonical.county !== canonical.county ||
    planCanonical.fips !== canonical.fips
  )
    throw Error(
      `Plan county ${plan.input.county} conflicts with canonical identity ${canonical.county} (${canonical.fips})`,
    );

  if (hasDuplicates(plan.input.data_groups))
    throw Error("Plan input.data_groups contains duplicates");
  const requestedSet = new Set(c.dataGroups);
  if (
    plan.input.data_groups.length !== requestedSet.size ||
    plan.input.data_groups.some((g) => !requestedSet.has(g))
  )
    throw Error("Plan input.data_groups does not match requested dataGroups");

  const pubEntries = Object.entries(plan.publications);
  const pubCanonicalKeys = new Set<string>();
  for (const [group] of pubEntries) {
    const key = canonicalGroupKey(group);
    if (pubCanonicalKeys.has(key))
      throw Error("Duplicate canonical publication group: " + group);
    pubCanonicalKeys.add(key);
    if (!requestedSet.has(group))
      throw Error("Plan includes unrelated publication group: " + group);
  }
  if (pubEntries.length !== requestedSet.size)
    throw Error("Plan is missing one or more requested publication groups");

  const sourceIds = Object.keys(plan.sources);
  const datasetIds = Object.keys(plan.datasets);
  const transformIds = Object.keys(plan.transforms);
  if (!sourceIds.length || !datasetIds.length || !transformIds.length)
    throw Error("Plan graph maps must be non-empty");

  const referencedSources = new Set<string>();
  const normalizedDatasets: Record<string, PlannedDataset> = {};
  for (const [datasetId, dataset] of Object.entries(plan.datasets)) {
    if (hasDuplicates(dataset.sources))
      throw Error(`Dataset ${datasetId} lists duplicate sources`);
    for (const sourceId of dataset.sources) {
      if (!Object.hasOwn(plan.sources, sourceId))
        throw Error(
          `Dataset ${datasetId} references unknown source ${sourceId}`,
        );
      referencedSources.add(sourceId);
    }
    if (dataset.sources.length > 1 && !dataset.assemble)
      throw Error(`Multi-source dataset ${datasetId} requires an assembler`);
    normalizedDatasets[datasetId] = dataset.assemble
      ? { sources: [...dataset.sources], assemble: dataset.assemble }
      : { sources: [...dataset.sources] };
  }
  for (const sourceId of sourceIds)
    if (!referencedSources.has(sourceId))
      throw Error(`Plan includes unreferenced source ${sourceId}`);

  const referencedDatasets = new Set<string>();
  const normalizedTransforms: Record<string, PlannedTransform> = {};
  for (const [transformId, transform] of Object.entries(plan.transforms)) {
    if (!Object.hasOwn(plan.datasets, transform.dataset))
      throw Error(
        `Transform ${transformId} references unknown dataset ${transform.dataset}`,
      );
    referencedDatasets.add(transform.dataset);
    normalizedTransforms[transformId] = { dataset: transform.dataset };
  }
  for (const datasetId of datasetIds)
    if (!referencedDatasets.has(datasetId))
      throw Error(`Plan includes unreferenced dataset ${datasetId}`);

  const transformPubCount = new Map<string, number>();
  const normalizedPublications: Record<string, string[]> = {};
  for (const [group, transforms] of pubEntries) {
    if (hasDuplicates(transforms))
      throw Error(`Publication ${group} lists duplicate transforms`);
    for (const transformId of transforms) {
      if (!Object.hasOwn(plan.transforms, transformId))
        throw Error(
          `Publication ${group} references unknown transform ${transformId}`,
        );
      transformPubCount.set(
        transformId,
        (transformPubCount.get(transformId) ?? 0) + 1,
      );
    }
    normalizedPublications[group] = [...transforms];
  }
  for (const transformId of transformIds) {
    const count = transformPubCount.get(transformId) ?? 0;
    if (count !== 1)
      throw Error(
        `Transform ${transformId} must belong to exactly one publication (found ${count})`,
      );
  }

  return {
    version: 1,
    configCommit: plan.config_commit,
    state: c.state,
    county: canonical.county,
    scriptCounty: canonical.scriptCounty,
    fips: canonical.fips,
    dataGroups: [...c.dataGroups],
    sources: Object.fromEntries(
      Object.entries(plan.sources).map(([id, s]) => [
        id,
        { mode: s.mode, host: s.host },
      ]),
    ),
    datasets: normalizedDatasets,
    transforms: normalizedTransforms,
    publications: normalizedPublications,
  };
}

export async function planCounty(
  cli: Cli,
  name: string,
  c: SharedInputCountyConfig,
  timeoutMs = 120000,
): Promise<CountyPlan> {
  const canonical = canonicalCounty(name, c);
  const args = [
    "prepare",
    "--plan",
    "--state",
    c.state,
    "--county",
    canonical.scriptCounty,
    ...c.dataGroups.flatMap((group) => ["--data-group", group]),
  ];
  let result: { ok: boolean; report: unknown };
  try {
    result = await cli(args, timeoutMs);
  } catch (e) {
    throw Error("Unsupported or failed CLI prepare --plan: " + String(e));
  }
  if (!result.ok)
    throw Error("CLI prepare --plan failed: " + short(result.report));
  return parseCountyPlan(result.report, name, c);
}

export async function validatePlannedCounty(
  cfg: Config,
  name: string,
  c: SharedInputCountyConfig,
  plan: CountyPlan,
): Promise<Map<string, ResolvedSourceConfig>> {
  if (!c.enabled) throw Error(`${name} is disabled`);
  if (c.owner !== cfg.nodeId) throw Error(`${name} owner mismatch`);
  const canonical = canonicalCounty(name, c);
  if (
    plan.state !== c.state ||
    plan.county !== canonical.county ||
    plan.fips !== canonical.fips
  )
    throw Error(`${name} plan identity conflicts with county config`);

  // Check canonical identity conflicts against other enabled counties in this node config.
  for (const [otherName, other] of Object.entries(cfg.counties)) {
    if (otherName === name || !other.enabled) continue;
    if (isSharedInputCounty(other)) {
      let otherCanonical: ReturnType<typeof canonicalCounty>;
      try {
        otherCanonical = canonicalCounty(otherName, other);
      } catch {
        continue;
      }
      if (other.state === c.state && otherCanonical.fips === canonical.fips)
        throw Error(
          `${name} conflicts with enabled county ${otherName} on canonical FIPS ${canonical.fips}`,
        );
    } else {
      const otherResolved = resolveCounty(otherName, other);
      if (
        other.state === c.state &&
        otherResolved.fips === canonical.fips &&
        c.dataGroups.includes(other.dataGroup)
      )
        throw Error(
          `${name} overlaps legacy county ${otherName} on FIPS ${canonical.fips} and group ${other.dataGroup}`,
        );
    }
  }

  // Track site and group pacing consistency across other enabled counties and all planned sources.
  type BrowserEndpoint = {
    label: string;
    site: string;
    profileDir?: string;
    interactiveBrowser?: boolean;
  };
  const sites = new Map<string, string>();
  const groups = new Map<string, number>();
  const externalEndpoints: BrowserEndpoint[] = [];

  const recordGroup = (group?: PacingPolicy["group"]) => {
    if (!group) return;
    if (groups.has(group.name) && groups.get(group.name) !== group.minGapMs)
      throw Error("Inconsistent group gap for " + group.name);
    groups.set(group.name, group.minGapMs);
  };
  const recordSite = (site: string, p: PacingPolicy) => {
    recordGroup(p.group);
    const settings = JSON.stringify(p);
    if (sites.has(site) && sites.get(site) !== settings)
      throw Error("Inconsistent site policy for " + site);
    sites.set(site, settings);
  };

  for (const [otherName, other] of Object.entries(cfg.counties)) {
    if (otherName === name || !other.enabled) continue;
    if (isSharedInputCounty(other)) {
      recordGroup(other.pacing.group);
      const overrideEntries = Object.keys(other.sources);
      if (
        !overrideEntries.length ||
        other.profileDir ||
        other.interactiveBrowser
      ) {
        externalEndpoints.push({
          label: otherName,
          site: other.site,
          profileDir: other.profileDir,
          interactiveBrowser: other.interactiveBrowser,
        });
      }
      for (const otherSourceId of overrideEntries) {
        const target = resolveSourceConfig(other, otherSourceId);
        recordSite(target.site, target.pacing);
        externalEndpoints.push({
          label: `${otherName}.${otherSourceId}`,
          site: target.site,
          profileDir: target.profileDir,
          interactiveBrowser: target.interactiveBrowser,
        });
      }
    } else {
      recordSite(other.site, other.pacing);
      externalEndpoints.push({
        label: otherName,
        site: other.site,
        profileDir: other.profileDir,
        interactiveBrowser: other.interactiveBrowser,
      });
    }
  }

  const resolvedSources = new Map<string, ResolvedSourceConfig>();
  const plannedProfiles = new Map<string, string>();
  const plannedEndpoints: BrowserEndpoint[] = [];

  for (const [sourceId, planned] of Object.entries(plan.sources)) {
    const label = `${name}.${sourceId}`;
    const resolved = resolveSourceConfig(c, sourceId);

    // Narrowed host consent check.
    if (
      !resolved.hosts.some(
        (h) => h.toLowerCase() === planned.host.toLowerCase(),
      )
    )
      throw Error(
        `${label} planned host ${planned.host} is not in consented hosts`,
      );

    // Access, disclaimer, browser, and credential checks (including inherited defaults).
    if (
      resolved.requiresDisclaimer &&
      resolved.params.disclaimerApproved !== true
    )
      throw Error(`${label} requires disclaimer approval`);
    if (resolved.browser?.engine === "camoucat")
      throw Error(`${label} camoucat browser is not supported on CLI prepare`);
    if (Boolean(resolved.browserPath) !== Boolean(resolved.profileDir))
      throw Error(`${label} needs browserPath and profileDir together`);
    if (resolved.browserSearchUrl) {
      const searchUrl = new URL(resolved.browserSearchUrl);
      if (
        !resolved.operatorBrowser ||
        searchUrl.host.toLowerCase() !== planned.host.toLowerCase()
      )
        throw Error(
          `${label} browserSearchUrl must target planned host ${planned.host} with operatorBrowser`,
        );
    }
    if (resolved.login) {
      const loginUrl = new URL(resolved.login.url);
      if (loginUrl.host.toLowerCase() !== planned.host.toLowerCase())
        throw Error(
          `${label} login URL host ${loginUrl.host} does not match planned host ${planned.host}`,
        );
      if (resolved.pacing.concurrency !== 1 || resolved.browserPath)
        throw Error(`${label} login needs one session without a browser`);
      throw Error(
        `${label} SSM login credentials are not supported by CLI prepare`,
      );
    }
    if (resolved.profileDir) {
      const normalized = resolvePath(resolved.profileDir);
      const existing = plannedProfiles.get(normalized);
      if (existing)
        throw Error(
          `${label} shares browser profileDir with planned source ${name}.${existing}`,
        );
      plannedProfiles.set(normalized, sourceId);
      await localCdpUrl(resolved.profileDir);
    }

    // Mode contracts: direct (list/file) vs list (date) vs bulk.
    if (planned.mode === "direct") {
      if (!resolved.list)
        throw Error(`${label} direct mode requires a CSV list file`);
      if (resolved.recent || resolved.backfill)
        throw Error(`${label} direct mode cannot use date schedules`);
      await readList(resolved.list);
    } else if (planned.mode === "list") {
      if (resolved.list)
        throw Error(`${label} list mode cannot use a direct CSV list file`);
      if (!resolved.recent && !resolved.backfill)
        throw Error(
          `${label} list mode requires a recent or backfill schedule`,
        );
      if (resolved.backfill?.importIndex || resolved.backfill?.cachedIndex)
        throw Error(
          `${label} list mode does not support legacy mortgage index prefixes`,
        );
    } else {
      // bulk mode
      if (resolved.recent || resolved.backfill)
        throw Error(`${label} bulk mode cannot use date schedules`);
      if (resolved.list) await readList(resolved.list);
    }

    recordSite(resolved.site, resolved.pacing);
    plannedEndpoints.push({
      label,
      site: resolved.site,
      profileDir: resolved.profileDir,
      interactiveBrowser: resolved.interactiveBrowser,
    });
    resolvedSources.set(sourceId, resolved);
  }

  // Interactive browser isolation across ALL planned sources and all other enabled endpoints.
  const collides = (a: BrowserEndpoint, b: BrowserEndpoint) =>
    a !== b &&
    (a.site === b.site ||
      (a.profileDir &&
        b.profileDir &&
        resolvePath(a.profileDir) === resolvePath(b.profileDir)));
  const allEndpoints = [...externalEndpoints, ...plannedEndpoints];
  for (const current of plannedEndpoints)
    if (
      current.interactiveBrowser &&
      allEndpoints.some((other) => collides(current, other))
    )
      throw Error(current.label + " needs a dedicated site and profile");
  for (const other of externalEndpoints)
    if (
      other.interactiveBrowser &&
      plannedEndpoints.some((current) => collides(other, current))
    )
      throw Error(other.label + " needs a dedicated site and profile");

  return resolvedSources;
}
