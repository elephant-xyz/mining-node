import { publicationStorage, type PublicationStorage } from "./build-space.ts";
import { join } from "node:path";
import {
  cleanupMerged,
  transformPrepared,
  publishValidated,
} from "./cli-publish.ts";
import { CliTransportError } from "./cli-serve.ts";
import { isSharedInputCounty, type County } from "./config.ts";
import { resolveCounty } from "./fips.ts";
import {
  Blocked,
  githubAtlas,
  groupKey,
  lock,
  publicPage,
  type AtlasClient,
  type Cli,
} from "./mortgage-publish.ts";
import { builtIn, resolveCli } from "./prepare-cli.ts";
import { stage } from "./updates.ts";
import { verifiedPackage } from "./runner.ts";
import { loadCounty } from "./settings.ts";

export type ResolveCli = () => ReturnType<typeof resolveCli>;

export function paths(root: string, c: County) {
  if (isSharedInputCounty(c))
    throw Error(c.county + " uses dataGroups, not single-group CLI paths");
  const key = groupKey(c.dataGroup);
  return {
    work: join(root, "publish-runs", c.county, key),
    prepareRoot: join(root, "prepare", c.county, key),
  };
}

export async function transformBatch(
  root: string,
  c: County,
  resolve: ResolveCli,
  limit?: number,
  log?: (line: string) => void,
) {
  const source = c.prepare?.transform;
  if (!source || isSharedInputCounty(c))
    throw Error(c.county + " needs prepare.transform");
  const { work, prepareRoot } = paths(root, c);
  const dir = join(work, "transform");
  const release = await lock(dir);
  try {
    // Idle scans need neither a CLI download nor a transform package.
    const transformZip = join(dir, source.sha256 + ".zip");
    let cli: Cli | undefined;
    return await transformPrepared({
      work,
      prepareRoot,
      county: c.county,
      dataGroup: c.dataGroup,
      script: builtIn(c) ?? ["--transform-zip", transformZip],
      limit,
      log,
      timeoutMs: c.publish?.timeoutMs,
      cli: async (args, timeout) => {
        if (!cli) {
          if (!builtIn(c))
            await stage(transformZip, (await verifiedPackage(source)).bytes);
          cli = (await resolve()).cli;
        }
        return cli(args, timeout).catch((e) => {
          if (e instanceof CliTransportError) throw e;
          return {
            ok: false,
            report: { error: String(e) },
          };
        });
      },
    });
  } finally {
    await release();
  }
}

export function atlasClient({
  dryRun,
  verificationId,
}: NonNullable<County["publish"]>): AtlasClient {
  if (dryRun) return { page: (repo, path) => publicPage(repo, path) };
  const token = process.env.ATLAS_GITHUB_TOKEN;
  if (!token) throw new Blocked("ATLAS_GITHUB_TOKEN is not set");
  return githubAtlas(token, fetch, verificationId);
}

export async function publishSnapshot(
  root: string,
  c: County,
  resolve: ResolveCli,
  beforeUpload: () => Promise<void>,
  client?: AtlasClient,
  log?: (line: string) => void,
  storage?: PublicationStorage,
) {
  const { publish } = c;
  const transform = c.prepare?.transform;
  if (!publish || !transform || isSharedInputCounty(c))
    throw Error(c.county + " needs prepare.transform and publish");
  const { county, fips } = resolveCounty(c.county, c);
  if (!county || !fips) throw new Blocked("No FIPS code for " + c.county);
  const { work, prepareRoot } = paths(root, c);
  const { dryRun, atlasRepo: repo, allowReplace } = publish;
  const atlas = client ?? atlasClient(publish);
  const release = await lock(work);
  try {
    if (!dryRun) await cleanupMerged({ work, prepareRoot, repo, atlas, log });
    const { cli, version } = await resolve();
    return await publishValidated({
      ...storage,
      county,
      state: c.state,
      fips,
      dataGroup: c.dataGroup,
      work,
      prepareRoot,
      transform:
        builtIn(c)
          ?.filter((_, i) => i % 2)
          .join(" / ") ?? transform.sha256.slice(0, 12),
      cli,
      cliVersion: version,
      atlas,
      repo,
      dryRun,
      allowReplace,
      beforeUpload,
      log,
    });
  } finally {
    await release();
  }
}

// The operator can still run both stages once, sharing the workers' locks.
export async function publishCounty(
  configPath: string,
  county: string,
  forceDryRun = false,
  log: (line: string) => void = console.log,
) {
  const load = () => loadCounty(configPath, county);
  const config = await load();
  const source = config.counties[county];
  if (!source?.prepare?.transform || !source.publish)
    throw Error(county + " needs prepare.transform and publish");
  const c = {
    ...source,
    county,
    publish: {
      ...source.publish,
      dryRun: forceDryRun || source.publish.dryRun,
    },
  };
  if (!c.publish.dryRun && (!c.enabled || !c.publish.enabled))
    throw new Blocked(county + " publishing is disabled");
  const pin = await resolveCli("data");
  const resolve = async () => pin;
  const { failed } = await transformBatch("data", c, resolve, undefined, log);
  const published = await publishSnapshot(
    "data",
    c,
    resolve,
    async () => {
      if (
        JSON.stringify((await load()).counties[county]) !==
        JSON.stringify(source)
      )
        throw new Blocked("Assignment changed");
    },
    undefined,
    log,
    publicationStorage(config.garbageCollection),
  );
  log(
    `${county}: ${published.outcome}, ${published.records} records` +
      (failed.length ? `, ${failed.length} failed` : "") +
      (published.cid
        ? `, groups.${groupKey(c.dataGroup)} ${published.cid}`
        : "") +
      (published.pr ? `, ${published.pr}` : "") +
      `; see ${join(paths("data", c).work, "out")}`,
  );
  return { ...published, failed };
}

if (import.meta.main) {
  if (process.env.INIT_CWD) process.chdir(process.env.INIT_CWD);
  const args = process.argv.slice(2);
  const county = args.find((a) => !a.startsWith("--"));
  if (!county) {
    console.error("Usage: node src/publish-run.ts <county> [--dry-run]");
    process.exit(2);
  }
  publishCounty(
    process.env.MINING_CONFIG ?? "config.yaml",
    county,
    args.includes("--dry-run"),
  ).then(
    ({ failed }) => process.exit(failed.length ? 1 : 0),
    (e) => {
      console.error(String(e));
      process.exit(1);
    },
  );
}
