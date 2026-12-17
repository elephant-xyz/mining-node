import { existsSync } from "node:fs";
import { mkdir, readFile, readdir } from "node:fs/promises";
import { join, dirname, basename } from "node:path";
import { prepareRun, localCdpUrl, validateRange } from "./cli-prepare.ts";
import { ensureElephantCli } from "./elephant-cli.ts";
import { readConfig, type County } from "./config.ts";
import { stage } from "./updates.ts";
import { elephantCli, groupKey, lock, type Cli } from "./mortgage-publish.ts";
import { verifiedPackage } from "./runner.ts";

export async function resolveCli(root: string) {
  const pin = await ensureElephantCli(join(root, "publish"));
  const [major, minor] = pin.version.split(".").map(Number);
  if (major === 2 && minor < 5)
    throw Error(
      `elephant-cli ${pin.version} has no prepare list/fetch; need 2.5.0+`,
    );
  return { cli: elephantCli(pin.binary), version: pin.version };
}

type Extra = { limit?: number; cli?: Cli };

// Both the scheduler and the operator hold the prepare root lock. The
// scheduler supplies a CLI paced through its shared request gate.
export async function prepareBatch(
  c: County,
  runDir: string,
  range: { from: string; to: string },
  extra: Extra,
  log: (line: string) => void = () => {},
) {
  if (!c.prepare) throw Error(c.county + " has no prepare block");
  const { bytes } = await verifiedPackage({
    packagePath: c.prepare.workflowZip,
    sha256: c.prepare.sha256,
  });
  const cache = join(dirname(runDir), ".workflows");
  await mkdir(cache, { recursive: true });
  const workflowZip = join(cache, c.prepare.sha256 + ".zip");
  await stage(workflowZip, bytes);
  let cli = extra.cli;
  if (!cli) {
    const pin = await resolveCli("data");
    log(`Using elephant-cli ${pin.version}`);
    cli = pin.cli;
  }
  const completed = join(dirname(runDir), ".completed");
  await mkdir(completed, { recursive: true });
  return prepareRun({
    county: c.county,
    state: c.state,
    dataGroup: c.dataGroup,
    workflowZip,
    params: c.prepare.params,
    ...range,
    runDir,
    cli,
    cdpUrl: c.profileDir ? await localCdpUrl(c.profileDir) : undefined,
    minGapMs: extra.cli ? 0 : c.pacing.minGapMs,
    timeoutMs: c.prepare.timeoutMs,
    limit: extra.limit,
    receipt: join(completed, basename(runDir) + ".json"),
    log,
  });
}

export async function prepareCounty(
  configPath: string,
  county: string,
  range: { from: string; to: string },
  extra: Extra = {},
  log: (line: string) => void = console.log,
) {
  validateRange(range);
  const config = readConfig(await readFile(configPath, "utf8"));
  const c = config.counties[county];
  if (!c?.prepare)
    throw Error(`${county} has no prepare block in ${configPath}`);
  const root = join("data", "prepare", county, groupKey(c.dataGroup));
  const release = await lock(root);
  try {
    const prefix = `${range.from}_${range.to}-manual-`;
    const active = (await readdir(root)).find(
      (name) =>
        name.startsWith(prefix) && !existsSync(join(root, name, "run.json")),
    );
    const runDir = join(
      root,
      active ?? prefix + new Date().toISOString().replace(/[:.]/g, "-"),
    );
    const run = await prepareBatch({ ...c, county }, runDir, range, extra, log);
    log(
      `${county}: ${run.fetched} fetched, ${run.failed.length} failed` +
        (run.stopped ? `, stopped (${run.stopped.reason})` : "") +
        (run.complete ? "" : ", list incomplete") +
        (run.more ? ", repeat to resume" : "") +
        `; see ${runDir}`,
    );
    return { run, runDir };
  } finally {
    await release();
  }
}

if (import.meta.main) {
  if (process.env.INIT_CWD) process.chdir(process.env.INIT_CWD);
  const [county, ...rest] = process.argv.slice(2);
  const flag = (name: string) => {
    const i = rest.indexOf(name);
    return i >= 0 ? rest[i + 1] : undefined;
  };
  const from = flag("--from");
  const to = flag("--to") ?? from;
  const limit = flag("--limit");
  if (!county || !from || !to || (limit && !/^\d+$/.test(limit))) {
    console.error(
      "Usage: node src/prepare-cli.ts <county> --from YYYY-MM-DD [--to YYYY-MM-DD] [--limit <records>]",
    );
    process.exit(2);
  }
  prepareCounty(
    process.env.MINING_CONFIG ?? "config.yaml",
    county,
    { from, to },
    { limit: limit ? Number(limit) : undefined },
  ).then(
    ({ run }) => process.exit(run.failed.length || run.stopped ? 1 : 0),
    (e) => {
      console.error(String(e));
      process.exit(1);
    },
  );
}
