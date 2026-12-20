import { createHash } from "node:crypto";
import { updatesSchema } from "./updates.ts";
import { validCron, weekdays } from "./publish-schedule.ts";
import { isAbsolute, resolve } from "node:path";
import { parse } from "yaml";
import { z } from "zod";

const slug = z.string().regex(/^[a-z0-9][a-z0-9-]{0,62}$/);
const absolute = z.string().refine(isAbsolute);
const date = z.iso.date();
const indexPrefix = z
  .string()
  .regex(/^indexes\/[a-z0-9-]+\/[a-zA-Z0-9_-][a-zA-Z0-9._-]*\/$/)
  .optional();
const policy = z.strictObject({
  group: z
    // Accept the legacy minGapMs: a group follows each site's learned gap.
    .strictObject({
      name: slug,
      minGapMs: z.int().min(100).max(15000).optional(),
    })
    .optional(),
  // Only the starting gap: the site pacer learns its own from responses.
  minGapMs: z.int().min(100).default(1000),
  dailyCap: z.int().positive().default(10000),
  concurrency: z.int().min(1).max(8).default(1),
  clearChallenge: z.int().nonnegative().default(0),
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
// Mortgage publishing to Atlas for one county. Off unless enabled; a dry run
// (the default) builds and validates the county CAR and tables but uploads
// nothing and opens no pull request. Tokens and storage keys come from the
// environment, never from this file.
const publish = z.strictObject({
  enabled: z.boolean().default(false),
  schedule: z
    .union([
      z.strictObject({ cron: z.string().refine(validCron), timeZone }),
      z.strictObject({
        weekday: z.enum(weekdays),
        runAt: clock,
        timeZone,
      }),
    ])
    .optional(),
  // Also publish once when the backfill pass finishes and its queue drains.
  onBackfillEnd: z.boolean().default(false),
  atlasRepo: z
    .string()
    .regex(/^[A-Za-z0-9-]+\/[A-Za-z0-9._-]+$/)
    .default("elephant-xyz/atlas"),
  dryRun: z.boolean().default(true),
  verificationId: slug.optional(),
  // Loans transformed at once; each runs OCR in elephant-cli.
  concurrency: z.int().min(1).max(4).default(1),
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
  allowReplace: z.boolean().default(false),
  timeoutMs: z.int().min(1000).max(600000).default(300000),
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
const source = z
  .strictObject({
    login: login.optional(),
    generation: z.int().positive().default(1),
    enabled: z.boolean().default(false),
    owner: slug,
    state: z.string().regex(/^[A-Z]{2}$/),
    // Five-digit county FIPS code. Leave it out to look it up from `state` and
    // the resolved county name. A county with no code sends no heartbeat.
    fips: z
      .string()
      .regex(/^[0-9]{5}$/)
      .optional(),
    site: slug,
    // The Atlas data group this county's run produces, as elephant-cli names
    // it (Mortgage, Permit, County, ...). It is part of the run's input and is
    // carried to every step: transform, the Atlas group, the heartbeat. The
    // node itself never branches on it. Defaults to Mortgage only so configs
    // written before this field keep working.
    dataGroup: z
      .string()
      .regex(/^(?=.{1,63}$)[A-Z][A-Za-z]*(?: [A-Z][A-Za-z]*)*$/)
      .default("Mortgage"),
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
    hosts: z.array(z.hostname()).min(1),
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
    browserPdfRedirect: z
      .strictObject({
        from: z.string().regex(/^\/(?:[\w-]+\/)*[\w-]+(?:\.[\w-]+)?$/),
        directory: z.string().regex(/^(?:\/[\w-]+)+\/$/),
      })
      .optional(),
    retryMs: z.int().min(1000).max(86400000).default(60000),
    pacing: policy.prefault({}),
    publish: publish.optional(),
    recent: z
      .strictObject({
        timeZone,
        runAt: clock.default("02:00"),
        lookbackDays: z.int().min(1).max(365).default(30),
      })
      .optional(),
    backfill: z
      .strictObject({
        startFrom: date,
        through: date,
        importIndex: indexPrefix,
        cachedIndex: indexPrefix,
        pass: slug.default("initial"),
      })
      .optional(),
  })
  .transform(({ exitIp: _legacy, ...county }, ctx) => {
    const { prepare, publish } = county;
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
    if (prepare && publish?.enabled) {
      if (!prepare.transform)
        ctx.addIssue({
          code: "custom",
          message: "CLI publishing needs prepare.transform",
        });
      publish.schedule ??= { cron: "0 * * * *", timeZone: "UTC" };
    }
    return { ...county, packagePath, sha256, docTypes: county.docTypes ?? [] };
  });
const schema = z.strictObject({
  platform: updatesSchema.optional(),
  updates: updatesSchema.optional(),
  nodeId: slug,
  // Send a status heartbeat per county. The API key comes from the
  // HEARTBEAT_API_KEY environment variable, never from this file.
  heartbeat: z
    .strictObject({
      url: z.url({ protocol: /^https$/ }),
      // The miner's public IPv4. Leave it out to have the node detect it.
      ipAddress: z.ipv4().optional(),
      intervalMs: z.int().min(10000).max(600000).default(60000),
    })
    .optional(),
  storage: z.discriminatedUnion("provider", [
    z.strictObject({ provider: z.literal("filesystem"), root: absolute }),
    z.strictObject({
      provider: z.literal("s3"),
      bucket: z.string().min(3),
      region: z.string().min(1),
    }),
  ]),
  counties: z.record(slug, source),
});
export type Config = z.infer<typeof schema>;
export type County = Config["counties"][string] & { county: string };
// A short digest of one county's settings, for spotting a change without
// sending the whole entry around.
export function settingsOf(c: County) {
  return createHash("sha256")
    .update(JSON.stringify(c))
    .digest("hex")
    .slice(0, 16);
}
export function readConfig(yaml: string): Config {
  const cfg = schema.parse(parse(yaml, { maxAliasCount: 0 }));
  const sites = new Map<string, string>();
  const groups = new Map<string, number | undefined>();
  for (const [name, c] of Object.entries(cfg.counties)) {
    if (
      c.publish?.verificationId &&
      (c.publish.dryRun || c.publish.allowReplace)
    )
      throw Error(
        name + " verification needs dryRun false and allowReplace false",
      );
    const camoucat = c.browser?.engine === "camoucat";
    if (
      camoucat &&
      (c.browserPath ||
        c.operatorBrowser ||
        c.interactiveBrowser ||
        c.browserSearchUrl ||
        c.browserPdfRedirect)
    )
      throw Error(
        name + " cannot combine camoucat with Chrome-only browser settings",
      );
    if (
      c.operatorBrowser &&
      (!c.browserPath || !c.profileDir || c.browserPdfRedirect)
    )
      throw Error(
        name + " needs a dedicated browser profile without PDF redirects",
      );
    if (c.interactiveBrowser) {
      if (!c.operatorBrowser || c.pacing.concurrency !== 1)
        throw Error(name + " needs a serial operator browser");
      if (
        c.enabled &&
        Object.values(cfg.counties).some(
          (other) =>
            other !== c &&
            other.enabled &&
            (other.site === c.site ||
              (other.profileDir &&
                resolve(other.profileDir) === resolve(c.profileDir!))),
        )
      )
        throw Error(name + " needs a dedicated site and profile");
    }
    if (c.browserPdfRedirect && (!c.browserPath || !c.profileDir))
      throw Error(name + " PDF delivery requires a browser profile");
    if (c.browserSearchUrl) {
      const url = new URL(c.browserSearchUrl);
      if (
        !c.operatorBrowser ||
        !c.hosts.includes(url.host) ||
        url.origin + url.pathname !== c.browserSearchUrl
      )
        throw Error(
          name + " needs an operator browser and one approved search URL",
        );
    }
    if (c.login) {
      const url = new URL(c.login.url);
      if (
        url.username ||
        url.password ||
        url.search ||
        url.hash ||
        !c.hosts.includes(url.host) ||
        c.login.username === c.login.password ||
        c.browserPath ||
        camoucat ||
        c.pacing.concurrency !== 1
      )
        throw Error(
          name + " needs one session and a dedicated HTTPS login form",
        );
    }
    if (
      c.publish?.enabled &&
      (c.owner !== cfg.nodeId ||
        (!c.publish.schedule && !(c.publish.onBackfillEnd && c.backfill)))
    )
      throw Error(name + " publish needs this node and a schedule or backfill");
    if (!c.enabled) continue;
    if (c.owner !== cfg.nodeId) throw Error(name + " owner mismatch");
    if (c.requiresDisclaimer && c.params.disclaimerApproved !== true)
      throw Error(name + " requires disclaimer approval");
    if (c.prepare?.list) {
      if (c.backfill || c.recent)
        throw Error(name + " takes a list or dates, not both");
    } else if (!c.backfill && !c.recent)
      throw Error(name + " missing schedule");
    if (
      c.backfill &&
      (c.backfill.startFrom < c.backfill.through ||
        (c.backfill.importIndex && c.backfill.cachedIndex) ||
        [c.backfill.importIndex, c.backfill.cachedIndex].some(
          (prefix) => prefix && !prefix.startsWith("indexes/" + name + "/"),
        ))
    )
      throw Error(name + " invalid backfill");
    if (!camoucat && Boolean(c.browserPath) !== Boolean(c.profileDir))
      throw Error(name + " needs browserPath and profileDir together");
    const group = c.pacing.group;
    if (group) {
      if (groups.has(group.name) && groups.get(group.name) !== group.minGapMs)
        throw Error("Inconsistent group gap for " + group.name);
      groups.set(group.name, group.minGapMs);
    }
    const settings = JSON.stringify(c.pacing);
    if (sites.has(c.site) && sites.get(c.site) !== settings)
      throw Error("Inconsistent site policy for " + c.site);
    sites.set(c.site, settings);
  }
  return cfg;
}
