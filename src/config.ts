import { updatesSchema } from "./updates.ts";
import { isAbsolute } from "node:path";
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
const source = z.strictObject({
  generation: z.int().positive().default(1),
  enabled: z.boolean().default(false),
  owner: slug,
  state: z.string().regex(/^[A-Z]{2}$/),
  site: slug,
  packagePath: absolute,
  sha256: z.string().regex(/^[0-9a-f]{64}$/),
  hosts: z.array(z.hostname()).min(1),
  params: z.record(z.string(), z.unknown()).default({}),
  docTypes: z.array(z.string().min(1)).min(1),
  exitIp: z.union([z.ipv4(), z.ipv6()]).optional(),
  requiresDisclaimer: z.boolean().default(false),
  browserPath: absolute.optional(),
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
});
const schema = z.strictObject({
  platform: updatesSchema.optional(),
  updates: updatesSchema.optional(),
  nodeId: slug,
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
  const sites = new Map<string, string>();
  for (const [name, c] of Object.entries(cfg.counties)) {
    if (c.browserPdfRedirect && (!c.browserPath || !c.profileDir))
      throw Error(name + " PDF delivery requires a browser profile");
    if (!c.enabled) continue;
    if (c.owner !== cfg.nodeId) throw Error(name + " owner mismatch");
    if (!c.exitIp) throw Error(name + " needs exitIp");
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
    if (Boolean(c.browserPath) !== Boolean(c.profileDir))
      throw Error(name + " needs browserPath and profileDir together");
    const settings = JSON.stringify([c.pacing, c.exitIp]);
    if (sites.has(c.site) && sites.get(c.site) !== settings)
      throw Error("Inconsistent site policy for " + c.site);
    sites.set(c.site, settings);
  }
  return cfg;
}
