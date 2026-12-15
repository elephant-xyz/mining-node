import { updatesSchema } from "./updates.ts";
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
  minGapMs: z.int().min(100).default(1500),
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
const browser = z.discriminatedUnion("engine", [
  z.strictObject({
    engine: z.literal("chrome"),
  }),
  z.strictObject({
    engine: z.literal("camoucat"),
    pythonPath: absolute,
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
    // the county's config name; a county with no code sends no heartbeat.
    fips: z
      .string()
      .regex(/^[0-9]{5}$/)
      .optional(),
    site: slug,
    packagePath: absolute,
    sha256: z.string().regex(/^[0-9a-f]{64}$/),
    hosts: z.array(z.hostname()).min(1),
    params: z.record(z.string(), z.unknown()).default({}),
    docTypes: z.array(z.string().min(1)).min(1),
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
    recent: z
      .strictObject({
        timeZone: z.string().refine((t) => {
          try {
            new Intl.DateTimeFormat("en", { timeZone: t });
            return true;
          } catch {
            return false;
          }
        }),
        runAt: z
          .string()
          .regex(/^([01]\d|2[0-3]):[0-5]\d$/)
          .default("02:00"),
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
  .transform(({ exitIp: _legacy, ...county }) => county);
// Loan-field extraction from archived documents with the macOS OCR engines (see extraction.ts).
const extraction = z.strictObject({
  enabled: z.boolean().default(false),
  counties: z.array(slug).min(1),
  years: z.strictObject({
    from: z.int().min(1800).max(2100),
    through: z.int().min(1800).max(2100),
  }),
  // The shared mortgage package (county-scripts dist/mortgage.zip). Leave it out to use the
  // one the signed county-scripts release installed; set it to pin a build.
  package: z
    .strictObject({
      packagePath: absolute,
      sha256: z.string().regex(/^[0-9a-f]{64}$/),
    })
    .optional(),
  // The Elephant CLI 2 binary that runs the package's transform, hash and validate.
  elephantCli: z.string().min(1).default("elephant-cli"),
  engines: z
    .array(z.enum(["vision", "livetext"]))
    .min(1)
    .default(["vision", "livetext"]),
  concurrency: z.int().min(1).max(8).default(2),
  batch: z.int().min(1).max(256).default(32),
  idleMs: z.int().min(60000).max(86400000).default(3600000),
  outputPrefix: z
    .string()
    .regex(/^[a-z][a-z0-9-]{0,62}$/)
    .default("extracted"),
});
const schema = z.strictObject({
  platform: updatesSchema.optional(),
  extraction: extraction.optional(),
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
export function readConfig(yaml: string): Config {
  const cfg = schema.parse(parse(yaml, { maxAliasCount: 0 }));
  const ex = cfg.extraction;
  if (ex) {
    if (ex.years.from < ex.years.through)
      throw Error("extraction years run newest first");
    if (["documents", "progress", "indexes"].includes(ex.outputPrefix))
      throw Error("extraction outputPrefix collides with the archive");
    for (const name of ex.counties)
      if (!cfg.counties[name])
        throw Error(name + " extraction needs a county entry for its state");
  }
  const sites = new Map<string, string>();
  for (const [name, c] of Object.entries(cfg.counties)) {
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
    if (!c.enabled) continue;
    if (c.owner !== cfg.nodeId) throw Error(name + " owner mismatch");
    if (c.requiresDisclaimer && c.params.disclaimerApproved !== true)
      throw Error(name + " requires disclaimer approval");
    if (!c.backfill && !c.recent) throw Error(name + " missing schedule");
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
    const settings = JSON.stringify(c.pacing);
    if (sites.has(c.site) && sites.get(c.site) !== settings)
      throw Error("Inconsistent site policy for " + c.site);
    sites.set(c.site, settings);
  }
  return cfg;
}
