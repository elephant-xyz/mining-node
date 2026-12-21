import { publicationStorage } from "./build-space.ts";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { ensureElephantCli } from "./elephant-cli.ts";
import { createArchive } from "./archive.ts";
import { isSharedInputCounty, readConfig } from "./config.ts";
import {
  buildLoans,
  finish,
  groupKey,
  lock,
  plan,
  readLast,
} from "./mortgage-publish.ts";
import { setup, type PublishCounty } from "./mortgage-publisher.ts";

// Runs one county's mortgage publish stage as a dry run: every loan is
// transformed and validated, the county CAR is hashed, validated and exported,
// and the Atlas page and pull request text are written under
// data/publish/<county>/out. Nothing is uploaded and no pull request opens.
//
//   node <release>/src/publish-cli.ts <county> [--limit <loans>]
//
// Run it from the node's working directory (on macOS installs,
// ~/.local/share/elephant-miner) so it reads the node's config.yaml (or
// MINING_CONFIG) and shares data/publish with the node, which resumes from
// what it built. The county needs a publish block; it may still be disabled.
export async function dryRunCounty(
  configPath: string,
  county: string,
  limit = Infinity,
  log: (line: string) => void = console.log,
) {
  const config = readConfig(await readFile(configPath, "utf8"));
  const configured = config.counties[county];
  if (!configured?.publish)
    throw Error(`${county} has no publish block in ${configPath}`);
  if (isSharedInputCounty(configured))
    throw Error(
      `${county} uses dataGroups and is not supported by legacy mortgage publish`,
    );
  const c = {
    ...configured,
    county,
    publish: { ...configured.publish, dryRun: true },
  } as PublishCounty;
  const archive = createArchive(config.storage);
  const root = join("data", "publish");
  const pin = await ensureElephantCli(root);
  log(`Using elephant-cli ${pin.version}`);
  const { o, clients, work } = await setup(
    c,
    archive,
    root,
    pin,
    config.updates,
  );
  o.log = log;
  const release = await lock(work);
  try {
    const planned = await plan(o);
    log(
      `${county}: ${planned.documents} documents with a PDF (${planned.seeded} with a parcel), ${planned.held} held`,
    );
    const built = await buildLoans(o, limit);
    log(
      `${county}: ${built.ok} loans built, ${built.failed} failed, ${built.pending} not built yet`,
    );
    const last = await readLast(work);
    const result = await finish({
      ...publicationStorage(config.garbageCollection),
      ...o,
      ...clients,
      repo: c.publish.atlasRepo,
      dryRun: true,
      allowReplace: c.publish.allowReplace,
      last,
    });
    log(
      `${county}: ${result.outcome}` +
        (result.cid
          ? `, groups.${groupKey(o.dataGroup)} ${result.cid}, ${result.loans} loans`
          : "") +
        `; see ${join(work, "out")}`,
    );
    return result;
  } finally {
    await release();
  }
}

if (import.meta.main) {
  if (process.env.INIT_CWD) process.chdir(process.env.INIT_CWD);
  const args = process.argv.slice(2);
  const at = args.indexOf("--limit");
  const limit = at === -1 ? Infinity : Number(args[at + 1]);
  const county = args.find(
    (a, i) => !a.startsWith("--") && (at === -1 || i !== at + 1),
  );
  if (!county || !(limit > 0)) {
    console.error("Usage: node src/publish-cli.ts <county> [--limit <loans>]");
    process.exit(2);
  }
  await dryRunCounty(process.env.MINING_CONFIG ?? "config.yaml", county, limit);
}
