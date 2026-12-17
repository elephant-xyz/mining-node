// The generic publish step for the new prepare path. Whatever `prepare fetch`
// left on disk becomes one data group on Atlas, the same way for every group:
//
//   prepared/<n>.zip -> transform --data-group <G> -> validate   (each ZIP)
//   -> hash (all of them into one county CAR) -> validate (the CAR)
//   -> export-tables (tables and the Atlas page entry)
//   -> upload (CAR and tables to IPFS) -> Atlas pull request
//
// No loans, seeds or other per-group logic: the transform script owns that.
// The prepared ZIPs stay on disk until the pull request that published them
// is merged; then cleanupMerged() deletes them. Their transformed records
// stay in <work>/records/ and go into every later CAR, because each publish
// replaces the whole group on Atlas.
import {
  link,
  mkdir,
  readFile,
  readdir,
  rm,
  stat,
  writeFile,
} from "node:fs/promises";
import { join } from "node:path";
import {
  Blocked,
  groupKey,
  writeJson,
  type AtlasClient,
  type Cli,
  type CountyPage,
} from "./mortgage-publish.ts";

export type PublishOptions = {
  county: string;
  state: string;
  fips: string;
  dataGroup: string;
  prepareRoot: string; // data/prepare/<county>/<group>: one folder per run
  work: string; // data/publish-runs/<county>/<group>
  transformZip: string; // verified by the caller
  transformSha256: string;
  cli: Cli;
  cliVersion: string;
  atlas: AtlasClient;
  repo: string;
  dryRun: boolean;
  allowReplace?: boolean;
  timeoutMs?: number;
  log?: (line: string) => void;
};

// What the node remembers between publishes, in <work>/state.json.
export type PublishState = {
  // The pull request still waiting to be merged, and the ZIPs it published.
  pending?: {
    pr: string;
    cid: string;
    zips: string[];
    names: string[]; // the transformed records it added, under <work>/records/
    records: number;
    at: number;
  };
  // Records already in the group on Atlas. Their prepared ZIPs are gone, so
  // their transformed ZIPs stay and go into every later CAR: a publish
  // replaces the whole group, so dropping them would drop them from Atlas.
  published?: string[];
  // Every group CID this node proposed, to tell its own from someone else's.
  cids: string[];
  last?: { pr: string; cid: string; records: number; at: number };
};

export type Published = {
  outcome: "empty" | "dry-run" | "unchanged" | "published";
  zips: number;
  records: number;
  failed: { zip: string; error: string }[];
  cid?: string;
  pr?: string;
};

const short = (value: unknown) => JSON.stringify(value).slice(0, 300);
const isDir = (path: string) =>
  stat(path).then(
    (s) => s.isDirectory(),
    () => false,
  );

async function readState(work: string): Promise<PublishState> {
  try {
    return JSON.parse(await readFile(join(work, "state.json"), "utf8"));
  } catch (e) {
    if ((e as NodeJS.ErrnoException).code === "ENOENT") return { cids: [] };
    throw e;
  }
}

// Every prepared.zip of every run of this county and group, oldest run first.
export async function preparedZips(prepareRoot: string) {
  if (!(await isDir(prepareRoot))) return [];
  const zips: string[] = [];
  for (const run of (await readdir(prepareRoot)).sort()) {
    const dir = join(prepareRoot, run, "prepared");
    if (!(await isDir(dir))) continue;
    for (const name of (await readdir(dir)).sort())
      if (name.endsWith(".zip")) zips.push(join(dir, name));
  }
  return zips;
}

export async function publishPrepared(o: PublishOptions): Promise<Published> {
  const log = o.log ?? (() => {});
  const key = groupKey(o.dataGroup);
  const state = await readState(o.work);
  const zips = await preparedZips(o.prepareRoot);
  const result: Published = {
    outcome: "empty",
    zips: zips.length,
    records: 0,
    failed: [],
  };
  if (!zips.length) return result;

  const out = join(o.work, "out");
  const group = join(o.work, "group"); // hash reads a directory of ZIPs
  const records = join(o.work, "records");
  await rm(out, { recursive: true, force: true });
  await rm(group, { recursive: true, force: true });
  await mkdir(out, { recursive: true });
  await mkdir(group, { recursive: true });
  await mkdir(records, { recursive: true });
  for (const name of state.published ?? []) {
    await link(join(records, name), join(group, name));
    result.records++;
  }
  const names: string[] = [];
  const added: string[] = []; // the prepared ZIPs behind `names`

  for (const [i, zip] of zips.entries()) {
    // <run>-<n>.zip: unique across runs, and traceable to the prepared ZIP.
    const name = zip.split("/").slice(-3, -2)[0] + "-" + zip.split("/").pop();
    const transformed = join(records, name);
    const fail = async (error: string) => {
      result.failed.push({ zip, error });
      await rm(transformed, { force: true });
      log(`${o.county}: ${zip} failed`);
    };
    const t = await o.cli(
      [
        "transform",
        "--input-zip",
        zip,
        "--transform-zip",
        o.transformZip,
        "--data-group",
        o.dataGroup,
        "--embed-captures",
        "--output-zip",
        transformed,
      ],
      o.timeoutMs ?? 300000,
    );
    if (!t.ok) {
      await fail("transform: " + short(t.report));
      continue;
    }
    const v = await o.cli([
      "validate",
      transformed,
      "--output-csv",
      join(out, `validate-${i + 1}.csv`),
    ]);
    if (!v.ok) {
      await fail("validate: " + short(v.report));
      continue;
    }
    await link(transformed, join(group, name));
    names.push(name);
    added.push(zip);
    result.records++;
  }
  if (!names.length) return result;

  const run = async (step: string, args: string[]) => {
    const r = await o.cli(args);
    if (!r.ok) throw Error(`${step} failed: ` + short(r.report));
    return r.report;
  };
  const car = join(out, `${o.county}-${key}.car`);
  await run("hash", [
    "hash",
    group,
    "--output-zip",
    join(out, "hashed"),
    "--output-csv",
    join(out, "hash.csv"),
    "--output-car",
    car,
  ]);
  await run("validate", [
    "validate",
    car,
    "--output-csv",
    join(out, "car-validate.csv"),
  ]);

  const path = `counties/${o.state}/${o.county}.json`;
  const page = await o.atlas.page(o.repo, path);
  const published = page?.groups?.[key]?.cid;
  const foreign =
    published && !state.cids.includes(published) ? published : null;
  if (foreign && !o.allowReplace && !o.dryRun)
    throw new Blocked(
      `${o.state}/${o.county} already publishes a ${key} group (${published}) this node did not publish; set publish.allowReplace after deciding how its records carry over`,
    );
  const atlasPage = join(out, "atlas", "counties", o.state, o.county + ".json");
  await mkdir(join(out, "atlas", "counties", o.state), { recursive: true });
  if (page) await writeFile(atlasPage, JSON.stringify(page, null, 2) + "\n");
  await run("export-tables", [
    "export-tables",
    car,
    "--output",
    join(out, "tables"),
    "--output-json",
    join(out, "tables-export.json"),
    "--atlas-page",
    atlasPage,
    "--county",
    o.county,
    "--state",
    o.state,
    "--fips",
    o.fips,
  ]);
  const updated = JSON.parse(await readFile(atlasPage, "utf8")) as CountyPage;
  const entry = updated.groups?.[key];
  if (!entry?.cid) throw Error(`export-tables wrote no ${key} group`);
  result.cid = entry.cid;

  const title = `${o.state}/${o.county}: ${key} group, ${result.records} records`;
  const body = [
    `${o.dataGroup} group for ${o.county}, ${o.state} (FIPS ${o.fips}), published by the mining node from elephant-cli prepare runs.`,
    "",
    "| | |",
    "| --- | --- |",
    `| groups.${key} cid | \`${entry.cid}\` |`,
    `| tables | \`${entry.tables}\` |`,
    `| schema | \`${entry.schema}\` |`,
    `| records | ${result.records} (${names.length} new from ${zips.length} prepared ZIPs, ${result.failed.length} failed transform or validation) |`,
    `| previous cid | ${state.last ? "`" + state.last.cid + "`" : "none"} |`,
    ...(foreign
      ? [
          `| replaces | \`${foreign}\`, a ${key} group this node did not publish |`,
        ]
      : []),
    `| transform package | \`${o.transformSha256.slice(0, 12)}\` |`,
    `| elephant-cli | ${o.cliVersion} |`,
    "",
    "Every record passed `elephant-cli transform` and `elephant-cli validate`. The county CAR also passed validation.",
    ...(o.dryRun
      ? ["", "**Dry run**: nothing was uploaded; do not merge."]
      : []),
  ].join("\n");
  await writeFile(join(out, "pr.md"), `# ${title}\n\n${body}\n`);

  if (o.dryRun) return { ...result, outcome: "dry-run" };
  if (
    state.pending?.cid === entry.cid ||
    (!state.pending && state.last?.cid === entry.cid)
  )
    return {
      ...result,
      outcome: "unchanged",
      pr: state.pending?.pr ?? state.last?.pr,
    };
  if (!o.atlas.propose) throw Error("Publishing needs a GitHub Atlas client");
  // Credentials (FILEBASE_* or IPFS_API and IPFS_API_TOKEN) come from the
  // node's environment.
  for (const [kind, file] of [
    ["car", car],
    ["tables", join(out, "tables")],
  ])
    await run(`upload of the ${kind}`, [
      "upload",
      file,
      "--output-json",
      join(out, `upload-${kind}.json`),
    ]);
  const pr = await o.atlas.propose({
    repo: o.repo,
    branch: `mining-node/${key}-${o.state.toLowerCase()}-${o.county}`,
    path,
    content: JSON.stringify(updated, null, 2) + "\n",
    title,
    body,
  });
  // The ZIPs in this proposal, including those of an earlier proposal it
  // replaces on the same branch. One that failed is not in it, so it stays on
  // disk after the merge and the next publish tries it again.
  state.pending = {
    pr,
    cid: entry.cid,
    zips: added,
    names,
    records: result.records,
    at: Date.now(),
  };
  if (!state.cids.includes(entry.cid)) state.cids.push(entry.cid);
  await mkdir(o.work, { recursive: true });
  await writeJson(join(o.work, "state.json"), state);
  log(`${o.county}: proposed ${pr}`);
  return { ...result, outcome: "published", pr };
}

export type Cleanup =
  | { outcome: "none" | "open" | "closed"; pr?: string }
  | { outcome: "deleted"; pr: string; deleted: number };

// Once the pull request that published the ZIPs is merged, delete exactly
// those ZIPs, and each run folder left with nothing to publish. A closed,
// unmerged pull request deletes nothing; the next publish proposes again.
export async function cleanupMerged(o: {
  work: string;
  prepareRoot: string;
  repo: string;
  atlas: AtlasClient;
  log?: (line: string) => void;
}): Promise<Cleanup> {
  const state = await readState(o.work);
  const pending = state.pending;
  if (!pending) return { outcome: "none" };
  if (!o.atlas.status)
    throw Error("Checking a pull request needs a GitHub Atlas client");
  const status = await o.atlas.status(o.repo, pending.pr);
  if (status === "open") return { outcome: "open", pr: pending.pr };
  if (status === "closed") {
    delete state.pending;
    await writeJson(join(o.work, "state.json"), state);
    return { outcome: "closed", pr: pending.pr };
  }
  let deleted = 0;
  for (const zip of pending.zips) {
    // Only ZIPs under this county's prepare folder, never anything else.
    if (!zip.startsWith(o.prepareRoot + "/")) continue;
    await rm(zip, { force: true });
    deleted++;
  }
  // Only runs this proposal published from: a run still fetching is untouched.
  const runs = new Set(
    pending.zips
      .filter((zip) => zip.startsWith(o.prepareRoot + "/"))
      .map((zip) => join(zip, "..", "..")),
  );
  for (const run of runs) {
    const left = await readdir(join(run, "prepared")).catch(
      () => [] as string[],
    );
    if (!left.some((n) => n.endsWith(".zip")))
      await rm(run, { recursive: true, force: true });
  }
  state.published = [
    ...new Set([...(state.published ?? []), ...pending.names]),
  ];
  state.last = {
    pr: pending.pr,
    cid: pending.cid,
    records: pending.records,
    at: Date.now(),
  };
  delete state.pending;
  await writeJson(join(o.work, "state.json"), state);
  o.log?.(`${pending.pr} merged: deleted ${deleted} prepared ZIPs`);
  return { outcome: "deleted", pr: pending.pr, deleted };
}
