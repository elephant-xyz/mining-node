import { execFile } from "node:child_process";
import { existsSync } from "node:fs";
import { promisify } from "node:util";
import { mkdir, readdir } from "node:fs/promises";
import { join, dirname, basename, resolve as resolvePath } from "node:path";
import {
  localCdpUrl,
  prepareRun,
  readList,
  validateRange,
} from "./cli-prepare.ts";
import { retireCliBinary } from "./cli-serve.ts";
import { ensureElephantCli } from "./elephant-cli.ts";
import type { County } from "./config.ts";
import { resolveCounty } from "./fips.ts";
import { stage } from "./updates.ts";
import { elephantCli, groupKey, lock, type Cli } from "./mortgage-publish.ts";
import { verifiedPackage } from "./runner.ts";
import { loadCounty } from "./settings.ts";

// The flags for a script elephant-cli has built in. Counties are named
// "san-diego-ca" here and "San_Diego" there; the CLI matches in any case.
export function builtIn(c: County) {
  if (!c.prepare?.source) return null;
  const { scriptCounty } = resolveCounty(c.county, c);
  return [
    "--state",
    c.state,
    "--county",
    scriptCounty,
    "--source",
    c.prepare.source,
  ];
}

export async function resolveCli(
  root: string,
): Promise<{ cli: Cli; version: string; binary?: string }> {
  // For testing an unreleased elephant-cli: the node uses this binary as it is.
  const local = process.env.ELEPHANT_CLI_BIN;
  if (local) {
    const { stdout } = await promisify(execFile)(local, ["--version"]);
    const version = stdout.trim().replace(/^elephant-cli /, "") + "-local";
    return { cli: elephantCli(local), version, binary: resolvePath(local) };
  }
  const pin = await ensureElephantCli(join(root, "publish"));
  return {
    cli: elephantCli(pin.binary),
    version: pin.version,
    binary: resolvePath(pin.binary),
  };
}

// Share one verified release across counties and batches without a GitHub
// request per batch. A running batch keeps its own immutable executable.
export function sharedCli(
  root: string,
  resolve?: () => ReturnType<typeof resolveCli>,
) {
  let release: ReturnType<typeof resolveCli> | undefined;
  let refreshAt = 0;
  return () => {
    if (!release || Date.now() >= refreshAt) {
      refreshAt = Date.now() + 900000;
      const previous = release;
      release = (resolve?.() ?? resolveCli(root)).then(
        (next) => {
          if (previous) {
            void previous.then(
              (prev) => {
                if (prev.binary && next.binary && prev.binary !== next.binary)
                  void retireCliBinary(prev.binary);
              },
              () => {},
            );
          }
          return next;
        },
        (e) => {
          if (previous) {
            console.warn(
              "CLI refresh failed, keeping the last verified release",
            );
            return previous;
          }
          release = undefined;
          throw e;
        },
      );
    }
    return release;
  };
}

type Extra = { limit?: number; cli?: Cli; list?: object[] };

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
  let script = builtIn(c)?.concat("--data-group", c.dataGroup);
  if (!script) {
    const { workflowZip: packagePath, sha256 } = c.prepare;
    if (!packagePath || !sha256) throw Error(c.county + " has no workflow");
    const { bytes } = await verifiedPackage({ packagePath, sha256 });
    const cache = join(dirname(runDir), ".workflows");
    await mkdir(cache, { recursive: true });
    const workflowZip = join(cache, sha256 + ".zip");
    await stage(workflowZip, bytes);
    script = ["--prepare-zip", workflowZip];
  }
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
    script,
    params: c.prepare.params,
    ...range,
    runDir,
    cli,
    cdpUrl: c.profileDir ? await localCdpUrl(c.profileDir) : undefined,
    minGapMs: extra.cli ? 0 : c.pacing.minGapMs,
    timeoutMs: c.prepare.timeoutMs,
    limit: extra.limit,
    list: extra.list,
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
  const config = await loadCounty(configPath, county);
  const c = config.counties[county];
  if (!c?.prepare) throw Error(`${county} has no prepare block`);
  const list = c.prepare.list ? await readList(c.prepare.list) : null;
  if (!list) validateRange(range);
  const root = join("data", "prepare", county, groupKey(c.dataGroup));
  const release = await lock(root);
  try {
    const prefix = `${list?.id ?? `${range.from}_${range.to}`}-manual-`;
    const active = (await readdir(root)).find(
      (name) =>
        name.startsWith(prefix) && !existsSync(join(root, name, "run.json")),
    );
    const runDir = join(
      root,
      active ?? prefix + new Date().toISOString().replace(/[:.]/g, "-"),
    );
    const run = await prepareBatch(
      { ...c, county },
      runDir,
      range,
      { ...extra, list: list?.rows },
      log,
    );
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
  const from = flag("--from") ?? "";
  const to = flag("--to") ?? from;
  const limit = flag("--limit");
  if (!county || (limit && !/^\d+$/.test(limit))) {
    console.error(
      "Usage: node src/prepare-cli.ts <county> [--from YYYY-MM-DD] [--to YYYY-MM-DD] [--limit <records>]",
    );
    process.exit(2);
  }
  prepareCounty(
    process.env.MINING_CONFIG ?? "config.yaml",
    county,
    { from, to },
    { limit: limit ? Number(limit) : undefined },
  ).then(
    ({ run }) =>
      process.exit(!run.complete || run.failed.length || run.stopped ? 1 : 0),
    (e) => {
      console.error(String(e));
      process.exit(1);
    },
  );
}
