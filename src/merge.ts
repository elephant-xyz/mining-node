import { readFile } from "node:fs/promises";
import { createArchive, type MergeResult, type Row } from "./archive.ts";
import { readConfig } from "./config.ts";

// Merges stored page sets into document.pdf. New downloads merge as they are
// saved; this command covers page sets stored before that, or a failed merge.
//
//   node <release>/src/merge.ts <county>                      every page set
//   node <release>/src/merge.ts <county> <year>/<instrument>  one document
//
// Run it from the node's working directory (on macOS installs,
// ~/.local/share/elephant-miner), so it reads the node's config.yaml (or
// MINING_CONFIG) and records progress in the data/merge the heartbeat reads.
// `npm run merge` works too: npm moves into the package, so the command goes
// back to the directory npm was started from.
export async function mergeCounty(
  configPath: string,
  county: string,
  only: string[] = [],
  log: (line: string) => void = console.log,
) {
  const config = readConfig(await readFile(configPath, "utf8"));
  const c = config.counties[county];
  if (!c) throw new Error(`Unknown county ${county}`);
  const archive = createArchive(config.storage);
  const root = `documents/${c.state}/${county}/`;
  const prefixes = only.length
    ? only.map((p) => (p.startsWith(root) ? p : root + p).replace(/\/?$/, "/"))
    : [root];
  const counts: Record<MergeResult | "failed", number> = {
    merged: 0,
    already: 0,
    pdf: 0,
    missing: 0,
    failed: 0,
  };
  for (const prefix of prefixes) {
    for await (const key of archive.list(prefix)) {
      if (!key.endsWith("/index.json")) continue;
      try {
        const receipt = JSON.parse((await archive.get(key))!.toString()) as Row;
        const result = await archive.merge(receipt);
        counts[result]++;
        if (result === "merged")
          log(`merged ${key.slice(0, -"index.json".length)}document.pdf`);
      } catch (error) {
        counts.failed++;
        log(`failed ${key}: ${String(error)}`);
      }
    }
  }
  log(
    `${county}: ${counts.merged} merged, ${counts.already} already merged, ${counts.pdf} saved as PDF, ${counts.failed} failed`,
  );
  return counts;
}

if (import.meta.main) {
  if (process.env.INIT_CWD) process.chdir(process.env.INIT_CWD);
  const [county, ...only] = process.argv.slice(2);
  if (!county) {
    console.error(
      "Usage: node src/merge.ts <county> [<year>/<instrument> ...]",
    );
    process.exit(2);
  }
  const counts = await mergeCounty(
    process.env.MINING_CONFIG ?? "config.yaml",
    county,
    only,
  );
  process.exitCode = counts.failed ? 1 : 0;
}
