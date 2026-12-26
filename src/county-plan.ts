import { access, constants } from "node:fs/promises";
import { homedir } from "node:os";
import { join, resolve as resolvePath } from "node:path";
import { z } from "zod";
import {
  VERIFICATION_IDS_PARAM,
  checkInteractiveIsolation,
  isSharedInputCounty,
  logicalIdPattern,
  policyTracker,
  resolveSourceConfig,
  validateVerificationSubset,
  type Config,
  type InteractiveEndpoint,
  type ResolvedSourceConfig,
  type SharedInputCountyConfig,
} from "./config.ts";
import { checkList, localCdpUrl } from "./cli-prepare.ts";
import { canonicalCounty, resolveCounty, resolveStateCounty } from "./fips.ts";
import { short, type Cli } from "./mortgage-publish.ts";

export const FULL_COMMIT_SHA = /^[0-9a-f]{40}$/;

const logicalIdSchema = z.string().regex(logicalIdPattern);
const fqdnHost = z
  .hostname()
  .refine((h) => h.includes(".") && h === h.toLowerCase());
const sourceSchema = z.strictObject({
  mode: z.enum(["direct", "list", "bulk"]),
  host: fqdnHost,
  // The CLI starts and closes this browser itself, once per list or fetch.
  browser: z
    .strictObject({
      required: z.literal(true),
      engine: z.literal("camoucat"),
    })
    .optional(),
});
const datasetSchema = z
  .strictObject({
    sources: z.array(logicalIdSchema).min(1),
    assemble: logicalIdSchema.nullish(),
  })
  .transform(({ sources, assemble }) =>
    assemble ? { sources, assemble } : { sources },
  );
const transformSchema = z.strictObject({
  dataset: logicalIdSchema,
});
const identityFields = z
  .array(z.string().regex(/^[A-Za-z0-9_]{1,128}$/))
  .min(1)
  .refine(
    (fields) => !hasDuplicates(fields),
    "Duplicate publication identity field",
  );
const planEnvelopeSchema = z.object({
  command: z.literal("prepare"),
  operation: z.string().optional(),
  ok: z.boolean().optional(),
  passed: z.boolean().optional(),
  error: z.unknown().optional(),
  error_kind: z.unknown().optional(),
  input: z.strictObject({
    state: z.string().regex(/^[A-Z]{2}$/),
    county: z.string().min(1),
    data_groups: z.array(z.string().min(1)).min(1),
  }),
  version: z.literal(1),
  config_commit: z.string().regex(FULL_COMMIT_SHA),
  sources: z.record(logicalIdSchema, sourceSchema),
  datasets: z.record(logicalIdSchema, datasetSchema),
  transforms: z.record(logicalIdSchema, transformSchema),
  publications: z.record(z.string().min(1), z.array(logicalIdSchema).min(1)),
  // The pinned CLI validates and resolves the rules. Only keep the group names.
  publication_priority: z.record(z.string().min(1), z.unknown()).optional(),
  publication_identities: z
    .record(z.string().min(1), identityFields)
    .refine(
      (groups) => Object.keys(groups).length > 0,
      "Missing publication identities",
    )
    .optional(),
});

export type PlannedSource = z.infer<typeof sourceSchema>;
export type SourceMode = PlannedSource["mode"];
export type PlannedDataset = z.infer<typeof datasetSchema>;
export type PlannedTransform = z.infer<typeof transformSchema>;

export type CountyPlan = {
  version: 1;
  /** The version the county's rows are under. */
  configCommit: string;
  /** The version of the scripts, if the rows stayed under an older one. */
  scriptsCommit?: string;
  state: string;
  county: string;
  scriptCounty: string;
  fips: string;
  dataGroups: string[];
  sources: Record<string, PlannedSource>;
  datasets: Record<string, PlannedDataset>;
  transforms: Record<string, PlannedTransform>;
  publications: Record<string, string[]>;
  publicationIdentities?: Record<string, string[]>;
  rankedGroups?: string[];
};

export type PinnedCountyPlan = {
  plan: CountyPlan;
  fingerprint: string;
  /** Set if the rows may be half-way to another plan, and must all move. */
  full?: boolean;
};

const hasDuplicates = (items: readonly string[]) =>
  new Set(items).size !== items.length;

export const sourceWorkerKey = (county: string, sourceId: string) =>
  `${county}~${sourceId}`;

/** The config version that runs, and that made what comes out. */
export const scriptsOf = ({
  configCommit,
  scriptsCommit,
}: Pick<CountyPlan, "configCommit" | "scriptsCommit">) =>
  scriptsCommit ?? configCommit;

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
  const subset = validateVerificationSubset(name, c);
  return JSON.stringify([
    c.state,
    canonical.county,
    canonical.fips,
    c.dataGroups,
    c.generation,
    ...(subset ? [subset.digest] : []),
  ]);
}

export function fingerprintVerificationSubset(
  fingerprint: string,
): string | undefined {
  try {
    const parsed = JSON.parse(fingerprint);
    return Array.isArray(parsed) && typeof parsed[5] === "string"
      ? parsed[5]
      : undefined;
  } catch {
    return undefined;
  }
}

function validatePlannedVerificationSubset(
  name: string,
  c: SharedInputCountyConfig,
  plan: CountyPlan,
): void {
  const subset = validateVerificationSubset(name, c);
  if (!subset) return;
  for (const datasetId of subset.assemblyDatasets) {
    if (!plan.datasets[datasetId]?.assemble)
      throw Error(
        `${name}.assembly.${datasetId} ${VERIFICATION_IDS_PARAM} requires a planned assembled dataset`,
      );
  }
  if (
    c.publish?.verificationId &&
    Object.values(plan.transforms).some(
      (t) => !subset.assemblyDatasets.includes(t.dataset),
    )
  )
    throw Error(
      name + " cannot publish a verification draft with an unscoped dataset",
    );
  for (const sourceId of subset.sources) {
    const consumers = Object.entries(plan.datasets).filter(([, ds]) =>
      ds.sources.includes(sourceId),
    );
    if (
      !consumers.length ||
      consumers.some(
        ([datasetId]) => !subset.assemblyDatasets.includes(datasetId),
      )
    )
      throw Error(
        `${name}.${sourceId} ${VERIFICATION_IDS_PARAM} requires matching planned assembly ${VERIFICATION_IDS_PARAM}`,
      );
  }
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
  if (plan.error != null)
    throw Error("CLI prepare --plan returned error: " + short(plan.error));
  if (plan.error_kind != null)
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

  const requested = new Set(c.dataGroups);
  if (
    hasDuplicates(plan.input.data_groups) ||
    plan.input.data_groups.length !== requested.size ||
    plan.input.data_groups.some((g) => !requested.has(g))
  )
    throw Error("Plan input.data_groups does not match requested dataGroups");

  const pubKeys = Object.keys(plan.publications);
  for (const group of pubKeys)
    if (!requested.has(group))
      throw Error("Plan includes unrelated publication group: " + group);
  if (pubKeys.length !== requested.size)
    throw Error("Plan is missing one or more requested publication groups");

  for (const group of Object.keys(plan.publication_identities ?? {}))
    if (!Object.hasOwn(plan.publications, group))
      throw Error("Unknown group in plan publication_identities: " + group);

  const rankedGroups = Object.keys(plan.publication_priority ?? {});
  for (const group of rankedGroups)
    if (!Object.hasOwn(plan.publication_identities ?? {}, group))
      throw Error("Missing identity for ranked publication: " + group);

  const referencedSources = new Set<string>();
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
  }
  for (const sourceId of Object.keys(plan.sources))
    if (!referencedSources.has(sourceId))
      throw Error(`Plan includes unreferenced source ${sourceId}`);

  const referencedDatasets = new Set<string>();
  for (const [transformId, transform] of Object.entries(plan.transforms)) {
    if (!Object.hasOwn(plan.datasets, transform.dataset))
      throw Error(
        `Transform ${transformId} references unknown dataset ${transform.dataset}`,
      );
    referencedDatasets.add(transform.dataset);
  }
  for (const datasetId of Object.keys(plan.datasets))
    if (!referencedDatasets.has(datasetId))
      throw Error(`Plan includes unreferenced dataset ${datasetId}`);

  const published = Object.values(plan.publications).flat();
  if (hasDuplicates(published))
    throw Error("A transform cannot belong to more than one publication");
  for (const transformId of published)
    if (!Object.hasOwn(plan.transforms, transformId))
      throw Error("Publication references unknown transform " + transformId);
  if (published.length !== Object.keys(plan.transforms).length)
    throw Error("Plan includes unreferenced transform");

  return {
    version: 1,
    configCommit: plan.config_commit,
    state: c.state,
    county: canonical.county,
    scriptCounty: canonical.scriptCounty,
    fips: canonical.fips,
    dataGroups: [...c.dataGroups],
    sources: plan.sources,
    datasets: plan.datasets,
    transforms: plan.transforms,
    publications: plan.publications,
    ...(rankedGroups.length > 0 && { rankedGroups }),
    ...(plan.publication_identities && {
      publicationIdentities: plan.publication_identities,
    }),
  };
}

const CLI_PLAN_EXEC_PREFIX = "Unsupported or failed CLI prepare --plan:";

/**
 * Whether an error thrown by `planCounty` looks like a transient CLI execution
 * failure rather than a deterministic manifest or schema incompatibility.
 */
export const isTransientPlanError = (message: string) =>
  message.startsWith(CLI_PLAN_EXEC_PREFIX);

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
    throw Error(`${CLI_PLAN_EXEC_PREFIX} ${String(e)}`);
  }
  if (!result.ok)
    throw Error("CLI prepare --plan failed: " + short(result.report));
  return parseCountyPlan(result.report, name, c);
}

/**
 * Whether a county with these sources can run beside the other enabled ones.
 */
export function checkOtherCounties(
  cfg: Pick<Config, "counties">,
  name: string,
  c: SharedInputCountyConfig,
  sourceIds: string[],
) {
  const canonical = canonicalCounty(name, c);
  const { recordGroup, recordSite } = policyTracker();
  const external: InteractiveEndpoint[] = [];

  for (const [otherName, other] of Object.entries(cfg.counties)) {
    if (otherName === name || !other.enabled) continue;
    if (isSharedInputCounty(other)) {
      let otherFips: string | undefined;
      try {
        otherFips = canonicalCounty(otherName, other).fips;
      } catch {}
      if (other.state === c.state && otherFips === canonical.fips)
        throw Error(
          `${name} conflicts with enabled county ${otherName} on canonical FIPS ${canonical.fips}`,
        );
      recordGroup(other.pacing.group);
      const overrideEntries = Object.keys(other.sources);
      if (
        !overrideEntries.length ||
        other.profileDir ||
        other.interactiveBrowser
      )
        external.push({ label: otherName, target: other });
      for (const otherSourceId of overrideEntries) {
        const target = resolveSourceConfig(other, otherSourceId);
        recordSite(target.site, target.pacing);
        external.push({ label: `${otherName}.${otherSourceId}`, target });
      }
      // Guard derived site collision when two shared-input counties share an explicit site.
      if (other.site === c.site)
        for (const sourceId of sourceIds)
          if (!Object.hasOwn(other.sources, sourceId))
            recordSite(`${other.site}~${sourceId}`, other.pacing);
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
      recordSite(other.site, other.pacing);
      external.push({ label: otherName, target: other });
    }
  }

  const planned = sourceIds.map((sourceId) => ({
    label: `${name}.${sourceId}`,
    target: resolveSourceConfig(c, sourceId),
  }));
  for (const { target } of planned) recordSite(target.site, target.pacing);
  checkInteractiveIsolation([...external, ...planned], planned);
}

/** The Python that runs the Camoucat a source requires, if it requires one. */
export function camoucatPython(
  planned: PlannedSource,
  { browser }: Pick<ResolvedSourceConfig, "browser">,
) {
  if (!planned.browser) return undefined;
  return browser?.engine === "camoucat"
    ? browser.pythonPath
    : join(homedir(), ".local/share/elephant-miner/camoucat-venv/bin/python");
}

async function checkRequiredBrowser(
  label: string,
  python: string,
  { browser, browserPath, profileDir }: ResolvedSourceConfig,
) {
  // The CLI starts a clean session of its own, with its own settings.
  if (
    browserPath ||
    profileDir ||
    browser?.engine === "chrome" ||
    (browser &&
      (browser.headless !== true ||
        !browser.geoip ||
        browser.os ||
        browser.diagnosticsDir))
  )
    throw Error(
      `${label} requires Camoucat, started by the CLI: of the browser settings it takes only browser.engine and browser.pythonPath`,
    );
  await access(python, constants.X_OK).catch(() => {
    throw Error(`${label} requires Camoucat, but ${python} cannot be run`);
  });
}

export async function validatePlannedCounty(
  cfg: Config,
  name: string,
  c: SharedInputCountyConfig,
  plan: CountyPlan,
): Promise<void> {
  validatePlannedVerificationSubset(name, c, plan);
  checkOtherCounties(cfg, name, c, Object.keys(plan.sources));

  const plannedProfiles = new Map<string, string>();
  for (const [sourceId, planned] of Object.entries(plan.sources)) {
    const label = `${name}.${sourceId}`;
    const resolved = resolveSourceConfig(c, sourceId);

    if (
      !resolved.hosts.some(
        (h) => h.toLowerCase() === planned.host.toLowerCase(),
      )
    )
      throw Error(
        `${label} planned host ${planned.host} is not in consented hosts`,
      );

    const python = camoucatPython(planned, resolved);
    if (python) await checkRequiredBrowser(label, python, resolved);
    else if (resolved.browser?.engine === "camoucat")
      throw Error(`${label} camoucat browser is not supported on CLI prepare`);
    if (resolved.browserSearchUrl) {
      const searchUrl = new URL(resolved.browserSearchUrl);
      if (searchUrl.host.toLowerCase() !== planned.host.toLowerCase())
        throw Error(
          `${label} browserSearchUrl must target planned host ${planned.host}`,
        );
    }
    if (resolved.login)
      throw Error(
        `${label} SSM login credentials are not supported by CLI prepare`,
      );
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

    if (planned.mode === "direct") {
      if (!resolved.list)
        throw Error(`${label} direct mode requires a CSV list file`);
      if (resolved.recent || resolved.backfill)
        throw Error(`${label} direct mode cannot use date schedules`);
      await checkList(resolved.list);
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
      if (resolved.recent || resolved.backfill)
        throw Error(`${label} bulk mode cannot use date schedules`);
      if (resolved.list) await checkList(resolved.list);
    }
  }

  for (const [sourceId, override] of Object.entries(c.sources)) {
    if (!override.proxy || Object.hasOwn(plan.sources, sourceId)) continue;
    const overrideHosts = new Set(
      (override.hosts ?? c.hosts).map((h) => h.toLowerCase()),
    );
    for (const [activeId, planned] of Object.entries(plan.sources)) {
      if (c.sources[activeId]?.proxy) continue;
      if (overrideHosts.has(planned.host.toLowerCase()))
        throw Error(
          `${name}.${sourceId} configures proxy ${override.proxy} but is not in the active plan while ${name}.${activeId} runs direct on ${planned.host}`,
        );
    }
  }
}
