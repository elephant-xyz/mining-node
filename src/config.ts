import { createHash } from "node:crypto";
import { availableParallelism } from "node:os";
import { updatesSchema } from "./updates.ts";
import { validCron, weekdays } from "./publish-schedule.ts";
import { isAbsolute, resolve } from "node:path";
import { parse } from "yaml";
import { z } from "zod";

export const slug = z.string().regex(/^[a-z0-9][a-z0-9-]{0,62}$/);
export const logicalIdPattern = /^[a-z][a-z0-9_-]{0,63}$/;
const logicalId = z.string().regex(logicalIdPattern);
const CANONICAL_PROXY_URL_RE = /^socks5:\/\/127\.0\.0\.1:([1-9][0-9]{0,4})$/;
export function isCanonicalProxyUrl(value: unknown): value is string {
  return (
    typeof value === "string" &&
    Number(CANONICAL_PROXY_URL_RE.exec(value)?.[1]) <= 65535
  );
}
const proxy = z.strictObject({
  url: z
    .string()
    .refine(isCanonicalProxyUrl, "Invalid loopback SOCKS5 proxy URL"),
});
const dataGroupName = z
  .string()
  .regex(/^(?=.{1,63}$)[A-Z][A-Za-z]*(?: [A-Z][A-Za-z]*)*$/);
const absolute = z.string().refine(isAbsolute);
const date = z.iso.date();
const indexPrefix = z
  .string()
  .regex(/^indexes\/[a-z0-9-]+\/[a-zA-Z0-9_-][a-zA-Z0-9._-]*\/$/)
  .optional();
const minGapMs = z.int().nonnegative();
const pacingGroup = z.strictObject({
  name: slug.describe(
    "The same name on every site of one service makes them share their pace",
  ),
  // Legacy group gaps are accepted. The site supplies its learned gap.
  minGapMs: minGapMs.max(15000).optional(),
});
const dailyCap = z.int().positive();
const concurrency = z.int().min(1);
const clearChallenge = z.int().nonnegative();
const policy = z.strictObject({
  group: pacingGroup
    .optional()
    .describe("Shares the pace with other sites of the same service"),
  minGapMs: minGapMs
    .default(1000)
    .describe(
      "Milliseconds between two requests to begin with. Each site then learns its own gap",
    ),
  fixedGap: z
    .boolean()
    .optional()
    .describe(
      "Never learn a gap shorter than minGapMs, for a site that blocks by rate",
    ),
  // No daily cap unless configured; adaptive gaps and 403/429 cooldowns still apply.
  dailyCap: dailyCap
    .optional()
    .describe(
      "Most requests to the site in one day. Without it there is no limit",
    ),
  concurrency: concurrency.describe("Downloads at once"),
  clearChallenge: clearChallenge
    .default(0)
    .describe(
      "Add 1 after you passed the site's check in the browser, so the node goes on",
    ),
});
const countyPolicy = policy.partial({ concurrency: true });
const sourcePolicy = z.strictObject({
  group: pacingGroup
    .optional()
    .describe("Shares the pace with other sites of the same service"),
  minGapMs: minGapMs
    .optional()
    .describe(
      "Milliseconds between two requests to begin with. Each site then learns its own gap",
    ),
  fixedGap: z
    .boolean()
    .optional()
    .describe(
      "Never learn a gap shorter than minGapMs, for a site that blocks by rate",
    ),
  dailyCap: dailyCap
    .optional()
    .describe(
      "Most requests to the site in one day. Without it there is no limit",
    ),
  concurrency: concurrency
    .optional()
    .describe("Downloads at once from this source"),
  clearChallenge: clearChallenge
    .optional()
    .describe(
      "Add 1 after you passed the site's check in the browser, so the node goes on",
    ),
});
const login = z.strictObject({
  deniedPath: z.string().regex(/^\/[\w./-]+$/),
  url: z.url({ protocol: /^https$/ }),
  region: z.string().regex(/^[a-z]{2}(-[a-z]+)+-\d+$/),
  username: z.string().regex(/^\/[A-Za-z0-9_./-]+$/),
  password: z.string().regex(/^\/[A-Za-z0-9_./-]+$/),
});
const timeZone = z.string().refine((t) => {
  try {
    new Intl.DateTimeFormat("en", { timeZone: t });
    return true;
  } catch {
    return false;
  }
});
const clock = z.string().regex(/^([01]\d|2[0-3]):[0-5]\d$/);
const httpsGatewayBase = z.url({ protocol: /^https$/ }).refine((raw) => {
  const url = new URL(raw);
  return !url.username && !url.password && !url.search && !url.hash;
}, "Invalid HTTPS gateway base URL");
// Mortgage publishing to Atlas for one county. Off unless enabled; a dry run
// (the default) builds and validates the county CAR and tables but uploads
// nothing and opens no pull request. Tokens and storage keys come from the
// environment, never from this file.
const publish = z.strictObject({
  enabled: z.boolean().default(false).describe("Publish this county"),
  schedule: z
    .union([
      z.strictObject({
        cron: z
          .string()
          .refine(validCron)
          .describe(
            'Minute, hour, day, month and weekday, such as "0 */6 * * *"',
          ),
        timeZone,
      }),
      z.strictObject({
        weekday: z.enum(weekdays),
        runAt: clock,
        timeZone,
      }),
    ])
    .optional(),
  // Also publish once when the backfill pass finishes and its queue drains.
  onBackfillEnd: z
    .boolean()
    .default(false)
    .describe("Also publish once when the backfill is done"),
  atlasRepo: z
    .string()
    .regex(/^[A-Za-z0-9-]+\/[A-Za-z0-9._-]+$/)
    .default("elephant-xyz/atlas"),
  dryRun: z
    .boolean()
    .default(true)
    .describe("Build and check only: upload nothing and open no pull request"),
  verificationId: slug.optional(),
  // Loans transformed at once; each runs OCR in elephant-cli.
  concurrency: z
    .int()
    .min(1)
    .max(4)
    .default(1)
    .describe("Loans transformed at once"),
  // Accept legacy configs. Publishers always use the managed release.
  elephantCli: absolute.optional(),
  // A pinned mortgage package; otherwise the signed county-scripts release's.
  package: z
    .strictObject({
      packagePath: absolute,
      sha256: z.string().regex(/^[0-9a-f]{64}$/),
    })
    .optional(),
  // Replace a mortgage group on the county's Atlas page this node did not publish.
  allowReplace: z
    .boolean()
    .default(false)
    .describe(
      "Replace a group on the county's Atlas page that this node did not publish",
    ),
  // By data group: the CID of another publisher's group to replace without
  // taking over its records. Any other CID on Atlas is refused.
  replaceGroups: z
    .record(dataGroupName, z.string().min(1))
    .optional()
    .describe(
      "By data group: the CID of another publisher's group on Atlas to replace. Any other CID is refused",
    ),
  pausedGroups: z
    .array(dataGroupName)
    .optional()
    .describe(
      "Data groups that are not published now. Their records are still mined",
    ),
  timeoutMs: z.int().min(1000).max(600000).default(300000),
  // Record identities belong to the pinned county manifest.
  carBaseline: z.strictObject({ gateway: httpsGatewayBase }).optional(),
});
const browser = z.discriminatedUnion("engine", [
  z.strictObject({
    engine: z.literal("chrome"),
  }),
  z.strictObject({
    engine: z.literal("camoucat"),
    pythonPath: absolute,
    diagnosticsDir: absolute.optional(),
    headless: z.union([z.boolean(), z.literal("virtual")]).default(true),
    os: z.enum(["macos", "linux", "windows"]).optional(),
    geoip: z.boolean().default(true),
  }),
]);
const browserPdfRedirect = z.strictObject({
  from: z.string().regex(/^\/(?:[\w-]+\/)*[\w-]+(?:\.[\w-]+)?$/),
  directory: z.string().regex(/^(?:\/[\w-]+)+\/$/),
});
const recent = z.strictObject({
  timeZone: timeZone.describe(
    "The county's time zone, such as America/New_York",
  ),
  runAt: clock
    .default("02:00")
    .describe('Local time of the daily run, such as "02:00"'),
  lookbackDays: z
    .int()
    .min(1)
    .max(365)
    .default(30)
    .describe("Days the first run looks back"),
});
const backfill = z.strictObject({
  startFrom: date.describe(
    'The newest day, where the backfill begins, such as "2026-10-31"',
  ),
  through: date.describe("The oldest day, where the backfill ends"),
  importIndex: indexPrefix,
  cachedIndex: indexPrefix,
  pass: slug
    .default("initial")
    .describe("A new name starts the backfill again"),
});
const sourceOverride = z.strictObject({
  site: slug.optional().describe("Sources with the same site share one pace"),
  hosts: z
    .array(z.hostname())
    .min(1)
    .optional()
    .describe(
      "Hosts this source may ask. Each must also be in the county's hosts",
    ),
  list: absolute
    .optional()
    .describe(
      "Full path of a CSV file with the records to fetch, instead of dates",
    ),
  recent: recent.optional().describe("New records, every day"),
  backfill: backfill
    .optional()
    .describe("Old records, from the newest day to the oldest"),
  params: z.record(z.string(), z.unknown()).optional(),
  batchSize: z
    .int()
    .positive()
    .max(100)
    .optional()
    .describe("Records fetched in one batch"),
  timeoutMs: z
    .int()
    .min(1000)
    .max(3600000)
    .optional()
    .describe("Milliseconds until a batch is given up"),
  retryMs: z
    .int()
    .min(1000)
    .max(86400000)
    .optional()
    .describe("Milliseconds before a failed download is tried again"),
  giveUp: z
    .boolean()
    .optional()
    .describe("Stop waiting for a download that keeps failing"),
  pacing: sourcePolicy.optional().describe("How fast this source is asked"),
  requiresDisclaimer: z.boolean().optional(),
  login: login.optional(),
  browser: browser.optional(),
  browserPath: absolute.optional(),
  profileDir: absolute.optional(),
  operatorBrowser: z.boolean().optional(),
  interactiveBrowser: z.boolean().optional(),
  browserSearchUrl: z.url({ protocol: /^https$/ }).optional(),
  browserPdfRedirect: browserPdfRedirect.optional(),
  proxy: slug.optional().describe("A name from proxies in the shared settings"),
});
export const DEFAULT_ASSEMBLY_TIMEOUT_MS = 1800000;
export const MAX_ASSEMBLY_TIMEOUT_MS = 7200000;
const assemblyOverride = z.strictObject({
  params: z.record(z.string(), z.unknown()).optional(),
  timeoutMs: z.int().min(1000).max(MAX_ASSEMBLY_TIMEOUT_MS).optional(),
});
const source = z
  .strictObject({
    login: login.optional(),
    generation: z
      .int()
      .positive()
      .default(1)
      .describe("Goes up only when another node takes the county over"),
    enabled: z.boolean().default(false),
    owner: slug.describe("The nodeId of the node that mines this county"),
    state: z
      .string()
      .regex(/^[A-Z]{2}$/)
      .describe("Two capital letters, such as FL"),
    // Five-digit county FIPS code. Leave it out to look it up from `state` and
    // the resolved county name. A county with no code sends no heartbeat.
    fips: z
      .string()
      .regex(/^[0-9]{5}$/)
      .optional()
      .describe(
        "Five-digit county code, in quotes. Without it the node looks it up",
      ),
    site: slug
      .optional()
      .describe("Counties with the same site share one pace"),
    // The Atlas data group this county's run produces, as elephant-cli names
    // it (Mortgage, Permit, County, ...). It is part of the run's input and is
    // carried to every step: transform, the Atlas group, the heartbeat. The
    // node itself never branches on it. Defaults to Mortgage only for legacy
    // single-group configs written before this field.
    // Reserve the original key position even when omitted. Legacy workers
    // compare the serialized assignment, so appending the default later
    // would make unchanged counties look reassigned across an upgrade.
    dataGroup: dataGroupName.optional().transform((name) => name ?? null),
    dataGroups: z
      .array(dataGroupName)
      .min(1)
      .optional()
      .describe("What to mine, such as County, Tax, Permit or Mortgage"),
    sources: z
      .record(logicalId, sourceOverride)
      .optional()
      .describe("Settings for single sources, by source id"),
    assembly: z
      .record(logicalId, assemblyOverride)
      .optional()
      .describe("Settings for joining sources, by dataset id"),
    // The new prepare path: elephant-cli `prepare list` and `prepare fetch`
    // run this county's workflow ZIP (one handler.js) and the node keeps
    // whatever each fetch returns. Until elephant-cli finds workflows from
    // county and data group itself, the county names its ZIP here.
    prepare: z
      .strictObject({
        // Either a source whose scripts elephant-cli has built in (a folder of
        // elephant-xyz/cli-configurations: state, county, data group, source
        // host), or the county's own workflow ZIP.
        source: z.hostname().optional(),
        // County for script selection, Atlas and FIPS lookup. Defaults to the entry name.
        county: z.string().min(1).optional(),
        workflowZip: absolute.optional(),
        // The records to fetch, as a CSV file. With one, the node never runs `prepare list`.
        list: absolute.optional(),
        batchSize: z.int().positive().max(100).optional(),
        sha256: z
          .string()
          .regex(/^[0-9a-f]{64}$/)
          .optional(),
        params: z.record(z.string(), z.unknown()).default({}),
        timeoutMs: z.int().min(1000).max(3600000).default(300000),
        // The transform script that turns each prepared.zip into the data
        // group (`elephant-cli transform --transform-zip`). Needed to publish.
        transform: z
          .strictObject({
            packagePath: absolute,
            sha256: z.string().regex(/^[0-9a-f]{64}$/),
          })
          .optional(),
      })
      .optional(),
    packagePath: absolute.optional(),
    sha256: z
      .string()
      .regex(/^[0-9a-f]{64}$/)
      .optional(),
    hosts: z
      .array(z.hostname())
      .min(1)
      .describe("Every host the county may ask"),
    params: z.record(z.string(), z.unknown()).default({}),
    docTypes: z.array(z.string().min(1)).min(1).optional(),
    // Read old configs without carrying obsolete network settings into sessions.
    exitIp: z.unknown().optional(),
    requiresDisclaimer: z.boolean().default(false),
    browser: browser.optional(),
    browserPath: absolute.optional(),
    operatorBrowser: z.boolean().optional(),
    interactiveBrowser: z.boolean().optional(),
    browserSearchUrl: z.url({ protocol: /^https$/ }).optional(),
    profileDir: absolute.optional(),
    browserPdfRedirect: browserPdfRedirect.optional(),
    retryMs: z
      .int()
      .min(1000)
      .max(86400000)
      .default(60000)
      .describe("Milliseconds before a failed download is tried again"),
    giveUp: z
      .boolean()
      .default(true)
      .describe("Stop waiting for a download that keeps failing"),
    pacing: countyPolicy
      .prefault({})
      .describe("How fast the county's sites are asked"),
    // No default here: it would change every stored county on an upgrade.
    recordConcurrency: z
      .int()
      .min(1)
      .max(256)
      .optional()
      .describe("Downloads of this county transformed at once, 16 if not set"),
    publish: publish
      .optional()
      .describe("When and how the county is published"),
    recent: recent.optional().describe("New records, every day"),
    backfill: backfill
      .optional()
      .describe("Old records, from the newest day to the oldest"),
  })
  .transform(({ exitIp: _legacy, ...county }, ctx) => {
    const { dataGroups, prepare, publish } = county;
    if (publish?.enabled && (dataGroups || prepare))
      publish.schedule ??= { cron: "0 * * * *", timeZone: "UTC" };
    for (const [setting, groups] of [
      ["replaceGroups", Object.keys(publish?.replaceGroups ?? {})],
      ["pausedGroups", publish?.pausedGroups ?? []],
    ] as const)
      for (const group of groups)
        if (!dataGroups?.includes(group))
          ctx.addIssue({
            code: "custom",
            path: ["publish", setting, group],
            message: `${group} is not in dataGroups`,
          });
    if (dataGroups) {
      if (
        new Set(dataGroups.map((g) => g.toLowerCase())).size !==
        dataGroups.length
      )
        ctx.addIssue({
          code: "custom",
          path: ["dataGroups"],
          message: "dataGroups must not contain duplicates",
        });
      if (
        county.dataGroup ||
        prepare ||
        county.packagePath ||
        county.sha256 ||
        county.docTypes
      )
        ctx.addIssue({
          code: "custom",
          message:
            "cannot combine dataGroups with dataGroup, prepare, or legacy handler settings",
        });
      const {
        dataGroup: _dataGroup,
        prepare: _prepare,
        packagePath: _packagePath,
        sha256: _sha256,
        docTypes: _docTypes,
        ...rest
      } = county;
      const { concurrency } = county.pacing;
      const defaultConcurrency = (own: object) => {
        const { login, interactiveBrowser } = { ...county, ...own };
        return login || interactiveBrowser ? 1 : 2;
      };
      const sources: Record<string, SourceOverrideConfig> = {};
      for (const [id, own] of Object.entries(county.sources ?? {}))
        sources[id] =
          concurrency === undefined && own.pacing?.concurrency === undefined
            ? {
                ...own,
                pacing: { ...own.pacing, concurrency: defaultConcurrency(own) },
              }
            : own;
      return {
        ...rest,
        pacing: policy.parse({
          ...county.pacing,
          concurrency: concurrency ?? defaultConcurrency({}),
        }),
        dataGroups,
        sources,
        assembly: county.assembly ?? {},
      };
    }
    if (publish?.carBaseline !== undefined) {
      ctx.addIssue({
        code: "custom",
        path: ["publish", "carBaseline"],
        message: "publish.carBaseline requires dataGroups",
      });
      return z.NEVER;
    }
    if (county.sources !== undefined) {
      ctx.addIssue({
        code: "custom",
        path: ["sources"],
        message: "sources require dataGroups",
      });
      return z.NEVER;
    }
    if (county.assembly !== undefined) {
      ctx.addIssue({
        code: "custom",
        path: ["assembly"],
        message: "assembly requires dataGroups",
      });
      return z.NEVER;
    }
    if (!county.site) {
      ctx.addIssue({
        code: "custom",
        path: ["site"],
        message: "site is required",
      });
      return z.NEVER;
    }
    if (prepare?.source) {
      if (prepare.workflowZip || prepare.sha256 || prepare.transform)
        ctx.addIssue({
          code: "custom",
          message: "prepare takes a source or ZIPs, not both",
        });
      prepare.transform = { packagePath: "", sha256: "" };
    } else if (prepare && (!prepare.workflowZip || !prepare.sha256))
      ctx.addIssue({
        code: "custom",
        message: "prepare needs a source, or workflowZip and sha256",
      });
    const packagePath =
      county.packagePath ?? prepare?.workflowZip ?? prepare?.source;
    const sha256 = county.sha256 ?? prepare?.sha256 ?? prepare?.source;
    if (!packagePath || !sha256 || (!prepare && !county.docTypes)) {
      ctx.addIssue({
        code: "custom",
        message: "Missing handler packagePath, sha256 or docTypes",
      });
      return z.NEVER;
    }
    if (prepare && publish?.enabled && !prepare.transform)
      ctx.addIssue({
        code: "custom",
        message: "CLI publishing needs prepare.transform",
      });
    const {
      dataGroups: _dataGroups,
      sources: _sources,
      assembly: _assembly,
      ...legacyRest
    } = county;
    const { concurrency = 1 } = county.pacing;
    if (concurrency > 8)
      ctx.addIssue({
        code: "custom",
        path: ["pacing", "concurrency"],
        message: "at most 8 simultaneous downloads",
      });
    return {
      ...legacyRest,
      pacing: policy.parse({ ...county.pacing, concurrency }),
      site: county.site,
      dataGroup: county.dataGroup ?? "Mortgage",
      packagePath,
      sha256,
      docTypes: county.docTypes ?? [],
    };
  });
const gcRetention = z.strictObject({
  abandonedScratchHours: z.int().positive().default(24),
  temporaryFilesHours: z.int().positive().default(24),
  adoptedLegacyHours: z.union([z.int().positive(), z.null()]).default(24),
  previousCarDays: z.int().nonnegative().default(0),
  logsDays: z.int().positive().default(7),
  cliVersions: z.int().positive().default(2),
  nodeVersions: z.int().positive().default(2),
  // A failed input can still be required by a reader. Only InputCleanup can release it.
  failedInputsDays: z.null().default(null),
});
const gcDiskPressure = z
  .strictObject({
    enabled: z.boolean().default(true),
    checkIntervalMinutes: z.int().positive().default(5),
    lowWatermarkGB: z
      .number()
      .positive()
      .default(100)
      .describe("Below this much free space the node cleans up sooner"),
    criticalWatermarkGB: z
      .number()
      .positive()
      .default(10)
      .describe("Below this much free space nothing new is downloaded"),
    resumeWatermarkGB: z
      .number()
      .positive()
      .default(30)
      .describe("Downloads go on above this much free space"),
  })
  .refine(
    (d) =>
      d.criticalWatermarkGB < d.resumeWatermarkGB &&
      d.resumeWatermarkGB <= d.lowWatermarkGB,
    "diskPressure requires criticalWatermarkGB < resumeWatermarkGB <= lowWatermarkGB",
  );
const gcLimits = z.strictObject({
  maxConcurrentDeletes: z.int().positive().default(4),
  batchSize: z.int().positive().default(1000),
});
const garbageCollection = z.strictObject({
  enabled: z.boolean().default(true),
  dryRun: z.boolean().default(false),
  packCars: z
    .boolean()
    .default(true)
    .describe("Keep uploaded CARs compressed until a build needs them"),
  dropPublishedYears: z
    .boolean()
    .default(true)
    .describe(
      "Delete the scanned documents of a finished year from this machine once the public Atlas confirms the upload of its package and nothing of that year waits",
    ),
  dropYearsWithRejected: z
    .boolean()
    .default(false)
    .describe(
      "Delete the documents of a finished year even if records of it were rejected. If a later script accepts one, the node downloads the year from IPFS and uploads it again",
    ),
  schedule: z
    .string()
    .refine(validCron, "Invalid cron expression")
    .default("0 * * * *"),
  retention: gcRetention.prefault({}),
  diskPressure: gcDiskPressure.prefault({}),
  limits: gcLimits.prefault({}),
});
export type GarbageCollectionConfig = z.infer<typeof garbageCollection>;

export const schema = z.strictObject({
  platform: z.union([z.boolean(), updatesSchema]).optional(),
  // Automatically pull updates from elephant-xyz/cli-configurations (new
  // commits for running dataGroups counties, and unattended migration from
  // legacy configs when a Manifest v1 lands). On by default; set false to opt out.
  cliConfigurations: z
    .boolean()
    .optional()
    .describe("Take new county scripts by itself. On unless false"),
  // Install the dashboard beside the node on macOS. On unless set to false.
  dashboard: z
    .boolean()
    .optional()
    .describe("Install this dashboard. On unless false"),
  updates: updatesSchema.optional(),
  nodeId: slug.describe("The node's name. Mining stops when it changes"),
  // Send a status heartbeat per county to HEARTBEAT_URL. On unless set to
  // false, so every node shows on the dashboard without a setting.
  heartbeat: z
    .union([
      z.literal(false),
      z.strictObject({
        // Ignored. Older config files still have it.
        url: z.string().optional(),
        // The miner's public IPv4. Leave it out to have the node detect it.
        ipAddress: z.ipv4().optional(),
        intervalMs: z.int().min(10000).max(600000).default(60000),
      }),
    ])
    .default({ intervalMs: 60000 }),
  storage: z.strictObject({
    provider: z.literal("filesystem"),
    root: absolute,
  }),
  garbageCollection: garbageCollection
    .optional()
    .describe("What is cleaned up and when"),
  // Node-wide limit on simultaneous non-OCR record transforms (and validate).
  // Omitted: defaults to CPU parallelism on macOS and uncapped elsewhere. Set a
  // positive integer to cap explicitly, or false to disable the cap.
  transformConcurrency: z
    .union([z.literal(false), z.int().min(1)])
    .optional()
    .describe("Transforms at once, for all counties. false means no limit"),
  // Node-wide limit on simultaneous OCR/mortgage record transforms, separate
  // from `transformConcurrency` so slow OCR never starves fast transforms.
  // Omitted: defaults to 4 on macOS and uncapped elsewhere. Set a positive
  // integer to cap explicitly, or false to disable the cap.
  ocrTransformConcurrency: z
    .union([z.literal(false), z.int().min(1)])
    .optional()
    .describe("Transforms with text recognition at once. false means no limit"),
  // Node-wide limit on simultaneous publication builds across all counties and
  // groups. Defaults to 6. Uploads do not count: one large and one small file
  // go at a time. Set a positive integer to override, or false to limit
  // neither builds nor uploads.
  publishConcurrency: z
    .union([z.literal(false), z.int().min(1)])
    .optional()
    .describe(
      "Files built at once, for all counties. The default is 6, false means no limit",
    ),
  buildInputGB: z
    .union([z.literal(false), z.number().positive()])
    .optional()
    .describe(
      "New records in GB that one build adds to a file. More of them go in with several builds, one after the other. The default is half of the free space above the reserve, false means all at once",
    ),
  // Ignored. Mortgages always go out by year; older config files can have it.
  packageByYearGB: z.unknown().optional(),
  proxies: z
    .record(slug, proxy)
    .optional()
    .describe("Proxies that a source can name"),
  counties: z.record(slug, source),
});

export function resolveTransformConcurrency(
  configured: Config["transformConcurrency"],
  platform: NodeJS.Platform = process.platform,
  parallelism = availableParallelism(),
): number | null {
  if (configured === false) return null;
  if (typeof configured === "number") return configured;
  return platform === "darwin" ? Math.max(1, parallelism) : null;
}

export function resolveOcrTransformConcurrency(
  configured: Config["ocrTransformConcurrency"],
  platform: NodeJS.Platform = process.platform,
): number | null {
  if (configured === false) return null;
  if (typeof configured === "number") return configured;
  return platform === "darwin" ? 4 : null;
}

export function resolvePublishConcurrency(
  configured: Config["publishConcurrency"],
): number | null {
  return configured === false ? null : (configured ?? 6);
}

export function garbageCollectionConfig(
  cfg: Pick<Config, "garbageCollection">,
): GarbageCollectionConfig {
  return cfg.garbageCollection ?? garbageCollection.parse({});
}
type ParsedCounty = z.infer<typeof source>;
type SourceOverrideConfig = z.infer<typeof sourceOverride>;
export type PacingPolicy = z.infer<typeof policy>;
export type LegacyCountyConfig = Extract<ParsedCounty, { dataGroup: string }>;
export type SharedInputCountyConfig = Omit<
  Extract<ParsedCounty, { dataGroups: string[] }>,
  "site"
> & {
  site: string;
  dataGroup?: undefined;
  prepare?: undefined;
  packagePath?: undefined;
  sha256?: undefined;
  docTypes?: undefined;
};
export type CountyConfig =
  | (LegacyCountyConfig & {
      dataGroups?: undefined;
      sources?: undefined;
      assembly?: undefined;
    })
  | SharedInputCountyConfig;
export type Config = Omit<z.infer<typeof schema>, "counties"> & {
  counties: Record<string, CountyConfig>;
};
export type County = CountyConfig & { county: string };
// A short digest of one county's settings, for spotting a change without
// sending the whole entry around.
export function settingsOf(c: County) {
  return createHash("sha256")
    .update(JSON.stringify(c))
    .digest("hex")
    .slice(0, 16);
}
export type LegacyCounty = Extract<County, { dataGroup: string }>;
type ResolvedSourceKeys =
  | "site"
  | "hosts"
  | "params"
  | "timeoutMs"
  | "retryMs"
  | "giveUp"
  | "requiresDisclaimer";
export type ResolvedSourceConfig = SourceOverrideConfig &
  Required<Pick<SourceOverrideConfig, ResolvedSourceKeys>> & {
    sourceId: string;
    pacing: PacingPolicy;
  };

export const VERIFICATION_IDS_PARAM = "verification_ids";
const MAX_VERIFICATION_IDS = 25;
const verificationIdsSchema = z
  .array(z.string().regex(/^[A-Za-z0-9]{1,32}$/))
  .min(1)
  .max(MAX_VERIFICATION_IDS)
  .refine((ids) => new Set(ids).size === ids.length);

export type VerificationSubset = {
  size: number;
  digest: string;
  assemblyDatasets: string[];
  sources: string[];
};

export function validateVerificationSubset(
  name: string,
  c: SharedInputCountyConfig,
  explicitDryRun = true,
): VerificationSubset | undefined {
  if (Object.hasOwn(c.params, VERIFICATION_IDS_PARAM))
    throw Error(
      `${name} cannot set ${VERIFICATION_IDS_PARAM} in county params; configure assembly.<dataset>.params and matching sources.<source>.params instead`,
    );
  let size = 0;
  let canonical: string | undefined;
  const check = (label: string, params?: Record<string, unknown>) => {
    if (!params || !Object.hasOwn(params, VERIFICATION_IDS_PARAM)) return false;
    const parsed = verificationIdsSchema.safeParse(
      params[VERIFICATION_IDS_PARAM],
    );
    if (!parsed.success)
      throw Error(
        `${label} ${VERIFICATION_IDS_PARAM} must be an array of 1..${MAX_VERIFICATION_IDS} distinct ASCII alphanumeric IDs (1..32 chars)`,
      );
    const key = JSON.stringify([...parsed.data].sort());
    if (canonical !== undefined && canonical !== key)
      throw Error(
        `${name} ${VERIFICATION_IDS_PARAM} sets must be identical across sources and assembly`,
      );
    canonical = key;
    size = parsed.data.length;
    return true;
  };
  const assemblyDatasets: string[] = [];
  for (const [datasetId, override] of Object.entries(c.assembly))
    if (check(`${name}.assembly.${datasetId}`, override.params))
      assemblyDatasets.push(datasetId);
  const sources: string[] = [];
  for (const [sourceId, override] of Object.entries(c.sources))
    if (check(`${name}.${sourceId}`, override.params)) sources.push(sourceId);
  if (sources.length > 0 && assemblyDatasets.length === 0)
    throw Error(
      `${name} source ${VERIFICATION_IDS_PARAM} requires matching assembly ${VERIFICATION_IDS_PARAM}`,
    );
  if (!canonical) return undefined;
  const pub = c.publish;
  if (
    !explicitDryRun ||
    !pub ||
    pub.allowReplace ||
    (pub.dryRun
      ? pub.verificationId !== undefined
      : !slug.safeParse(pub.verificationId).success)
  )
    throw Error(
      `${name} ${VERIFICATION_IDS_PARAM} requires explicit publish.dryRun, a verificationId for uploads and no allowReplace`,
    );
  const digest = createHash("sha256")
    .update(
      pub.verificationId
        ? "verification-subset-draft-v1:" + pub.verificationId + ":" + canonical
        : "verification-subset-v1:" + canonical,
    )
    .digest("hex");
  return { digest, size, assemblyDatasets, sources };
}

export function verificationSubsetDigest(
  c: CountyConfig,
  name = "county",
): string | undefined {
  return isSharedInputCounty(c)
    ? validateVerificationSubset(name, c)?.digest
    : undefined;
}

export function isSharedInputCounty<T extends CountyConfig>(
  c: T,
): c is Extract<T, SharedInputCountyConfig> {
  return c.dataGroups !== undefined;
}

export function resolveAssemblyConfig(
  c: SharedInputCountyConfig,
  datasetId: string,
) {
  const override = Object.hasOwn(c.assembly, datasetId)
    ? c.assembly[datasetId]
    : undefined;
  return {
    params: { ...override?.params },
    timeoutMs: override?.timeoutMs ?? DEFAULT_ASSEMBLY_TIMEOUT_MS,
  };
}

export function resolveSourceConfig(
  c: SharedInputCountyConfig,
  sourceId: string,
): ResolvedSourceConfig {
  if (!logicalIdPattern.test(sourceId))
    throw Error("Invalid source ID: " + sourceId);
  const override = Object.hasOwn(c.sources, sourceId)
    ? c.sources[sourceId]
    : undefined;
  return {
    sourceId,
    // `~` is RFC 3986 unreserved and excluded from both slug and sourceId,
    // avoiding collisions with explicit sites and `"group:<name>"` pacer keys.
    site: override?.site ?? `${c.site}~${sourceId}`,
    hosts: [...(override?.hosts ?? c.hosts)],
    list: override?.list,
    recent: override?.list ? undefined : (override?.recent ?? c.recent),
    backfill: override?.list ? undefined : (override?.backfill ?? c.backfill),
    params: { ...c.params, ...override?.params },
    batchSize: override?.batchSize,
    timeoutMs: override?.timeoutMs ?? 300000,
    retryMs: override?.retryMs ?? c.retryMs,
    giveUp: override?.giveUp ?? c.giveUp,
    pacing: policy.parse({ ...c.pacing, ...override?.pacing }),
    requiresDisclaimer: override?.requiresDisclaimer ?? c.requiresDisclaimer,
    login: override?.login ?? c.login,
    browser: override?.browser ?? c.browser,
    browserPath: override?.browserPath ?? c.browserPath,
    profileDir: override?.profileDir ?? c.profileDir,
    operatorBrowser: override?.operatorBrowser ?? c.operatorBrowser,
    interactiveBrowser: override?.interactiveBrowser ?? c.interactiveBrowser,
    browserSearchUrl: override?.browserSearchUrl ?? c.browserSearchUrl,
    browserPdfRedirect: override?.browserPdfRedirect ?? c.browserPdfRedirect,
    proxy: override?.proxy,
  };
}

export function resolveSourceProxy(
  cfg: Pick<Config, "proxies">,
  target: Pick<ResolvedSourceConfig, "proxy">,
): string | undefined {
  if (target.proxy === undefined) return undefined;
  const url = cfg.proxies?.[target.proxy]?.url;
  if (!isCanonicalProxyUrl(url)) throw Error(`Unknown proxy ${target.proxy}`);
  return url;
}

type AccessTarget = Omit<ResolvedSourceConfig, "sourceId" | "timeoutMs">;

function validateAccess(label: string, target: AccessTarget, enabled: boolean) {
  if (
    target.proxy &&
    // The CLI sends the Camoucat it starts itself through the proxy.
    (target.browser?.engine === "chrome" ||
      target.browserPath ||
      target.profileDir ||
      target.operatorBrowser ||
      target.interactiveBrowser ||
      target.browserSearchUrl ||
      target.browserPdfRedirect)
  )
    throw Error(label + " cannot combine proxy with browser settings");
  const camoucat = target.browser?.engine === "camoucat";
  if (
    camoucat &&
    (target.browserPath ||
      target.operatorBrowser ||
      target.interactiveBrowser ||
      target.browserSearchUrl ||
      target.browserPdfRedirect)
  )
    throw Error(
      label + " cannot combine camoucat with Chrome-only browser settings",
    );
  if (
    target.operatorBrowser &&
    (!target.browserPath || !target.profileDir || target.browserPdfRedirect)
  )
    throw Error(
      label + " needs a dedicated browser profile without PDF redirects",
    );
  if (
    target.interactiveBrowser &&
    (!target.operatorBrowser || target.pacing.concurrency !== 1)
  )
    throw Error(label + " needs a serial operator browser");
  if (target.browserPdfRedirect && (!target.browserPath || !target.profileDir))
    throw Error(label + " PDF delivery requires a browser profile");
  if (target.browserSearchUrl) {
    const url = new URL(target.browserSearchUrl);
    if (
      !target.operatorBrowser ||
      !target.hosts.includes(url.host) ||
      url.origin + url.pathname !== target.browserSearchUrl
    )
      throw Error(
        label + " needs an operator browser and one approved search URL",
      );
  }
  if (target.login) {
    const url = new URL(target.login.url);
    if (
      url.username ||
      url.password ||
      url.search ||
      url.hash ||
      !target.hosts.includes(url.host) ||
      target.login.username === target.login.password ||
      target.browserPath ||
      camoucat ||
      target.pacing.concurrency !== 1
    )
      throw Error(
        label + " needs one session and a dedicated HTTPS login form",
      );
  }
  if (!enabled) return;
  if (target.requiresDisclaimer && target.params.disclaimerApproved !== true)
    throw Error(label + " requires disclaimer approval");
  if (!camoucat && Boolean(target.browserPath) !== Boolean(target.profileDir))
    throw Error(label + " needs browserPath and profileDir together");
}

function validateBackfill(
  label: string,
  countyName: string,
  bf?: z.infer<typeof backfill>,
) {
  if (
    bf &&
    (bf.startFrom < bf.through ||
      (bf.importIndex && bf.cachedIndex) ||
      [bf.importIndex, bf.cachedIndex].some(
        (prefix) => prefix && !prefix.startsWith("indexes/" + countyName + "/"),
      ))
  )
    throw Error(label + " invalid backfill");
}

export type InteractiveEndpoint = {
  label: string;
  target: Pick<
    ResolvedSourceConfig,
    "site" | "profileDir" | "interactiveBrowser"
  >;
};

export function policyTracker() {
  const sites = new Map<string, string>();
  const groups = new Map<string, number | undefined>();
  const recordGroup = (group?: PacingPolicy["group"]) => {
    if (!group) return;
    if (groups.has(group.name) && groups.get(group.name) !== group.minGapMs)
      throw Error("Inconsistent group gap for " + group.name);
    groups.set(group.name, group.minGapMs);
  };
  const recordSite = (site: string, p: PacingPolicy) => {
    recordGroup(p.group);
    // Each may run its own number at once: the site counts them together.
    const settings = JSON.stringify({
      ...p,
      concurrency: undefined,
      fixedGap: p.fixedGap || undefined,
    });
    if (sites.has(site) && sites.get(site) !== settings)
      throw Error(
        `Inconsistent site policy for ${site}: running counties on one site need the same pacing`,
      );
    sites.set(site, settings);
  };
  return { recordGroup, recordSite };
}

export function checkInteractiveIsolation(
  endpoints: readonly InteractiveEndpoint[],
  scope: readonly InteractiveEndpoint[] = endpoints,
) {
  const collides = (a: InteractiveEndpoint, b: InteractiveEndpoint) =>
    a !== b &&
    (a.target.site === b.target.site ||
      (a.target.profileDir &&
        b.target.profileDir &&
        resolve(a.target.profileDir) === resolve(b.target.profileDir)));
  for (const current of endpoints) {
    if (!current.target.interactiveBrowser) continue;
    const against = scope.includes(current) ? endpoints : scope;
    if (against.some((other) => collides(current, other)))
      throw Error(current.label + " needs a dedicated site and profile");
  }
}

export type RawCounty = Record<string, unknown> & {
  enabled?: unknown;
  publish?: { dryRun?: unknown };
};
/** The settings as written, without defaults. */
export type RawConfig = Record<string, unknown> & {
  counties: Record<string, RawCounty>;
};
export const readYaml = (yaml: string) =>
  parse(yaml, { maxAliasCount: 0, logLevel: "error" });

export const readConfig = (yaml: string) => checkConfig(readYaml(yaml));

/** The settings with their defaults, if they are valid and fit together. */
export function checkConfig(raw: RawConfig): Config {
  const parsed = schema.parse(raw);
  const counties: Record<string, CountyConfig> = {};
  for (const [name, c] of Object.entries(parsed.counties))
    counties[name] = "dataGroups" in c ? { ...c, site: c.site ?? name } : c;
  const cfg: Config = { ...parsed, counties };
  const { recordGroup, recordSite } = policyTracker();
  const enabledEndpoints: InteractiveEndpoint[] = [];
  for (const [name, c] of Object.entries(cfg.counties)) {
    if (
      c.publish?.verificationId &&
      (c.publish.dryRun || c.publish.allowReplace || c.publish.replaceGroups)
    )
      throw Error(
        name +
          " verification needs dryRun false, allowReplace false and no replaceGroups",
      );
    validateAccess(name, c, c.enabled);
    if (
      c.publish?.enabled &&
      (c.owner !== cfg.nodeId ||
        (!c.publish.schedule && !(c.publish.onBackfillEnd && c.backfill)))
    )
      throw Error(name + " publish needs this node and a schedule or backfill");
    if (isSharedInputCounty(c)) {
      validateVerificationSubset(
        name,
        c,
        typeof raw.counties[name]?.publish?.dryRun === "boolean",
      );
      if (c.enabled) {
        if (c.owner !== cfg.nodeId) throw Error(name + " owner mismatch");
        validateBackfill(name, name, c.backfill);
        recordGroup(c.pacing.group);
        if (!Object.keys(c.sources).length)
          enabledEndpoints.push({ label: name, target: c });
      }
      for (const [sourceId, override] of Object.entries(c.sources)) {
        const label = `${name}.${sourceId}`;
        resolveSourceProxy(cfg, override);
        for (const host of override.hosts ?? [])
          if (!c.hosts.includes(host))
            throw Error(`${label} host ${host} is not in county hosts`);
        if (override.list && (override.backfill || override.recent))
          throw Error(label + " takes a list or dates, not both");
        const target = resolveSourceConfig(c, sourceId);
        validateAccess(label, target, c.enabled);
        if (!c.enabled) continue;
        validateBackfill(label, name, override.backfill);
        recordSite(target.site, target.pacing);
        enabledEndpoints.push({ label, target });
      }
      continue;
    }
    if (!c.enabled) continue;
    if (c.owner !== cfg.nodeId) throw Error(name + " owner mismatch");
    if (c.prepare?.list) {
      if (c.backfill || c.recent)
        throw Error(name + " takes a list or dates, not both");
    } else if (!c.backfill && !c.recent)
      throw Error(name + " missing schedule");
    validateBackfill(name, name, c.backfill);
    recordSite(c.site, c.pacing);
    enabledEndpoints.push({ label: name, target: c });
  }
  checkInteractiveIsolation(enabledEndpoints);
  return cfg;
}
