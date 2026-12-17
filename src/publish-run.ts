import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { cleanupMerged, publishPrepared } from "./cli-publish.ts";
import { readConfig } from "./config.ts";
import { ensureElephantCli } from "./elephant-cli.ts";
import { countyFips } from "./fips.ts";
import {
  Blocked,
  elephantCli,
  githubAtlas,
  groupKey,
  lock,
  publicPage,
  type AtlasClient,
} from "./mortgage-publish.ts";
import { MIN_CLI, supportsPrepare } from "./prepare-cli.ts";
import { verifiedPackage } from "./runner.ts";

// Publishes what the new prepare path left on disk for one county:
//
//   node <release>/src/publish-run.ts <county> [--dry-run]
//
// First, if the last proposal's Atlas pull request was merged, its prepared
// ZIPs are deleted. Then every prepared ZIP on disk is transformed and
// validated, hashed with the records already on Atlas into one county CAR,
// uploaded, and proposed to Atlas. The county needs `prepare.transform` and a
// `publish` block (atlasRepo, dryRun, allowReplace); it may be disabled.
// Run it from the node's working directory, like prepare-run.
export async function publishCounty(
  configPath: string,
  county: string,
  forceDryRun = false,
  log: (line: string) => void = console.log,
) {
  const config = readConfig(await readFile(configPath, "utf8"));
  const c = config.counties[county];
  const transform = c?.prepare?.transform;
  if (!c || !transform || !c.publish)
    throw Error(
      `${county} needs prepare.transform and a publish block in ${configPath}`,
    );
  const fips = countyFips(county, c);
  if (!fips) throw new Blocked("No FIPS code for " + county);
  await verifiedPackage(transform);
  const dryRun = forceDryRun || c.publish.dryRun;
  let atlas: AtlasClient;
  if (dryRun) atlas = { page: (repo, path) => publicPage(repo, path) };
  else {
    const token = process.env.ATLAS_GITHUB_TOKEN;
    if (!token) throw new Blocked("ATLAS_GITHUB_TOKEN is not set");
    atlas = githubAtlas(token);
  }
  const pin = await ensureElephantCli(join("data", "publish"));
  if (!supportsPrepare(pin.version))
    throw Error(
      `elephant-cli ${pin.version} is too old; need ${MIN_CLI.join(".")}+`,
    );
  const key = groupKey(c.dataGroup);
  const prepareRoot = join("data", "prepare", county, key);
  const work = join("data", "publish-runs", county, key);
  const release = await lock(work);
  try {
    const cleaned = dryRun
      ? { outcome: "none" as const }
      : await cleanupMerged({
          work,
          prepareRoot,
          repo: c.publish.atlasRepo,
          atlas,
          log,
        });
    const published = await publishPrepared({
      county,
      state: c.state,
      fips,
      dataGroup: c.dataGroup,
      prepareRoot,
      work,
      transformZip: transform.packagePath,
      transformSha256: transform.sha256,
      cli: elephantCli(pin.binary),
      cliVersion: pin.version,
      atlas,
      repo: c.publish.atlasRepo,
      dryRun,
      allowReplace: c.publish.allowReplace,
      timeoutMs: c.publish.timeoutMs,
      log,
    });
    log(
      `${county}: ${published.outcome}, ${published.records} records` +
        (published.failed.length ? `, ${published.failed.length} failed` : "") +
        (published.cid ? `, groups.${key} ${published.cid}` : "") +
        (published.pr ? `, ${published.pr}` : "") +
        `; see ${join(work, "out")}`,
    );
    return { cleaned, published };
  } finally {
    await release();
  }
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
    ({ published }) => process.exit(published.failed.length ? 1 : 0),
    (e) => {
      console.error(String(e));
      process.exit(1);
    },
  );
}
