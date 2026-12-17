import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { prepareRun, localCdpUrl } from "./cli-prepare.ts";
import { ensureElephantCli } from "./elephant-cli.ts";
import { readConfig } from "./config.ts";
import { elephantCli, groupKey } from "./mortgage-publish.ts";
import { verifiedPackage } from "./runner.ts";

// Runs the new prepare path for one county and one date range, outside the
// node's scheduler: `prepare list`, then `prepare fetch` for each record, into
// a run folder under data/prepare/<county>/<group>/.
//
//   node <release>/src/prepare-cli.ts <county> --from 2026-12-01 --to 2026-12-01
//     [--limit <records>] [--cdp-url ws://127.0.0.1:<port>/devtools/browser/<id>]
//
// Run it from the node's working directory (on macOS installs,
// ~/.local/share/elephant-miner) so it reads the node's config.yaml (or
// MINING_CONFIG). The county needs a `prepare` block; it may still be
// disabled. Without --cdp-url, a county with a dedicated Chrome profile uses
// that Chrome; otherwise the workflow gets no browser.
export const MIN_CLI = [2, 5, 0];

export function supportsPrepare(version: string) {
  const parts = version.split(".").map(Number);
  for (let i = 0; i < MIN_CLI.length; i++)
    if (parts[i] !== MIN_CLI[i]) return parts[i] > MIN_CLI[i];
  return true;
}

export async function prepareCounty(
  configPath: string,
  county: string,
  range: { from: string; to: string },
  extra: { limit?: number; cdpUrl?: string } = {},
  log: (line: string) => void = console.log,
) {
  const config = readConfig(await readFile(configPath, "utf8"));
  const c = config.counties[county];
  if (!c?.prepare)
    throw Error(`${county} has no prepare block in ${configPath}`);
  await verifiedPackage({
    packagePath: c.prepare.workflowZip,
    sha256: c.prepare.sha256,
  });
  const pin = await ensureElephantCli(join("data", "publish"));
  if (!supportsPrepare(pin.version))
    throw Error(
      `elephant-cli ${pin.version} has no prepare list/fetch; need ${MIN_CLI.join(".")}+`,
    );
  log(`Using elephant-cli ${pin.version}`);
  const cdpUrl =
    extra.cdpUrl ??
    (c.profileDir ? await localCdpUrl(c.profileDir) : undefined);
  const stamp = new Date().toISOString().replace(/[:.]/g, "-");
  const runDir = join(
    "data",
    "prepare",
    county,
    groupKey(c.dataGroup),
    `${range.from}_${range.to}-${stamp}`,
  );
  const run = await prepareRun({
    county,
    state: c.state,
    dataGroup: c.dataGroup,
    workflowZip: c.prepare.workflowZip,
    params: c.prepare.params,
    from: range.from,
    to: range.to,
    runDir,
    cli: elephantCli(pin.binary),
    cdpUrl,
    minGapMs: c.pacing.minGapMs,
    timeoutMs: c.prepare.timeoutMs,
    limit: extra.limit,
    log,
  });
  log(
    `${county}: ${run.fetched} fetched, ${run.failed.length} failed` +
      (run.stopped ? `, stopped (${run.stopped.reason})` : "") +
      (run.complete ? "" : ", list incomplete") +
      `; see ${runDir}`,
  );
  return { run, runDir };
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
      "Usage: node src/prepare-cli.ts <county> --from YYYY-MM-DD [--to YYYY-MM-DD] [--limit <records>] [--cdp-url <ws-url>]",
    );
    process.exit(2);
  }
  prepareCounty(
    process.env.MINING_CONFIG ?? "config.yaml",
    county,
    { from, to },
    { limit: limit ? Number(limit) : undefined, cdpUrl: flag("--cdp-url") },
  ).then(
    ({ run }) => process.exit(run.failed.length || run.stopped ? 1 : 0),
    (e) => {
      console.error(String(e));
      process.exit(1);
    },
  );
}
