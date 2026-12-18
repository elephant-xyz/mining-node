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
// stay in <work>/validated/ and go into every later CAR, because each publish
// replaces the whole group on Atlas.
import {
  link,
  mkdir,
  readFile,
  readdir,
  rename,
  rm,
  stat,
  writeFile,
} from "node:fs/promises";
import { basename, dirname, join } from "node:path";
import {
  Blocked,
  groupKey,
  short,
  writeJson,
  readJson,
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
  transform: string; // what transformed the records, for the pull request
  cli: Cli;
  cliVersion: string;
  atlas: AtlasClient;
  repo: string;
  dryRun: boolean;
  allowReplace?: boolean;
  beforeUpload?: () => Promise<void>;
  log?: (line: string) => void;
};

// What the node remembers between publishes, in <work>/state.json.
export type PublishState = {
  // The pull request still waiting to be merged, and the ZIPs it published.
  pending?: {
    pr: string;
    cid: string;
    names: string[]; // the transformed records it added, under <work>/validated/
  };
  // Records already in the group on Atlas. Their prepared ZIPs are gone, so
  // their transformed ZIPs stay and go into every later CAR: a publish
  // replaces the whole group, so dropping them would drop them from Atlas.
  published?: string[];
  // Both uploads can succeed even if the Atlas proposal fails.
  uploaded?: number;
  // Every group CID this node uploaded, to tell its own from someone else's.
  cids: string[];
  last?: { pr?: string; cid: string };
};

export type Published = {
  outcome: "empty" | "dry-run" | "unchanged" | "published";
  records: number;
  cid?: string;
  pr?: string;
};

// Cleanup may remove a completed run while the transform worker scans it.
async function list(dir: string) {
  try {
    return await readdir(dir);
  } catch (e) {
    const code = (e as NodeJS.ErrnoException).code;
    if (code === "ENOENT" || code === "ENOTDIR") return [];
    throw e;
  }
}

async function readState(work: string) {
  const state = await readJson<PublishState>(join(work, "state.json"), {
    cids: [],
  });
  // A merged or pending proposal proves coverage even on older nodes.
  const covered =
    (state.published?.length ?? 0) + (state.pending?.names.length ?? 0);
  return { ...state, uploaded: Math.max(state.uploaded ?? 0, covered) };
}

export async function uploadedRecords(work: string): Promise<number> {
  return (await readState(work)).uploaded;
}

// Every prepared.zip of every run of this county and group, oldest run first.
export async function preparedZips(prepareRoot: string) {
  const zips: string[] = [];
  for (const run of await list(prepareRoot)) {
    const dir = join(prepareRoot, run, "prepared");
    for (const name of await list(dir))
      if (name.endsWith(".zip")) zips.push(join(dir, name));
  }
  return zips.sort();
}

type TransformOptions = Pick<
  PublishOptions,
  "work" | "prepareRoot" | "county" | "cli" | "dataGroup" | "log"
> & { script: string[]; timeoutMs?: number; limit?: number };

function recordName(zip: string) {
  return basename(dirname(dirname(zip))) + "-" + basename(zip);
}

async function validatedRecords(work: string) {
  return new Set(
    (await list(join(work, "validated"))).filter((name) =>
      name.endsWith(".zip"),
    ),
  );
}

// A county may switch from dates to a CSV. Count prior date records once,
// whether awaiting transformation, validated or already cleaned up at merge.
export async function dateRecords(prepareRoot: string, work: string) {
  const names = new Set((await preparedZips(prepareRoot)).map(recordName));
  for (const name of await validatedRecords(work)) names.add(name);
  return [...names].filter((name) => !name.startsWith("list-")).length;
}

// Records whose last transform or validation failed, so date coverage can
// count a day as transformed once each record has passed or failed.
const failedPath = (work: string) => join(work, "failed.json");

// Each date run's records with what has become of them, for date coverage.
export async function recordDays(prepareRoot: string, work: string) {
  const validated = await validatedRecords(work);
  const failed = new Set(await readJson<string[]>(failedPath(work), []));
  const names = new Set((await preparedZips(prepareRoot)).map(recordName));
  for (const name of [...validated, ...failed]) names.add(name);
  const days: Record<
    string,
    { records: string[]; validated: string[]; failed: string[] }
  > = {};
  for (const name of [...names].sort()) {
    const date = /^\d{4}-\d{2}-\d{2}(?=-)/.exec(name)?.[0];
    if (!date) continue;
    const d = (days[date] ??= { records: [], validated: [], failed: [] });
    d.records.push(name);
    if (validated.has(name)) d.validated.push(name);
    else if (failed.has(name)) d.failed.push(name);
  }
  const state = await readState(work);
  const published = state.published ?? [];
  return {
    days,
    published,
    uploaded: [...published, ...(state.pending?.names ?? [])],
  };
}

export async function transformPrepared(o: TransformOptions) {
  const records = join(o.work, "validated");
  const stage = join(o.work, "staging");
  await mkdir(records, { recursive: true });
  const zips = await preparedZips(o.prepareRoot);
  const ready = await validatedRecords(o.work);
  const todo = zips.filter((zip) => !ready.has(recordName(zip)));
  const result = {
    prepared: ready.size + todo.length,
    validated: ready.size,
    failed: [] as { zip: string; error: string }[],
    more: false,
  };
  if (!todo.length) return result;

  // A pass ends at its original last ZIP, even if fetch keeps adding more.
  // Retry failed records on the next pass instead of blocking later batches.
  const cursor = join(o.work, "transform-cursor.json");
  const [after, through]: string[] = o.limit
    ? await readJson<string[]>(cursor, [])
    : [];
  const end = through ?? todo.at(-1)!;
  const remaining = todo.filter((zip) => (!after || zip > after) && zip <= end);
  const batch = remaining.slice(0, o.limit);
  result.more = batch.length < remaining.length;

  // Never expose a partial transform or failed validation to the publisher.
  await rm(stage, { recursive: true, force: true });
  await mkdir(stage);
  for (const zip of batch) {
    const name = recordName(zip);
    const transformed = join(stage, name);
    const fail = (error: string) => {
      result.failed.push({ zip, error });
      o.log?.(`${o.county}: ${zip} failed: ${error}`);
    };
    const t = await o.cli(
      [
        "transform",
        "--input-zip",
        zip,
        ...o.script,
        "--data-group",
        o.dataGroup,
        "--embed-captures",
        "--output-zip",
        transformed,
      ],
      o.timeoutMs ?? 300000,
    );
    if (!t.ok) {
      fail("transform: " + short(t.report));
      continue;
    }
    const v = await o.cli([
      "validate",
      transformed,
      "--output-csv",
      join(stage, name + ".csv"),
    ]);
    if (!v.ok) {
      fail("validate: " + short(v.report));
      continue;
    }

    await rename(transformed, join(records, name));
    result.validated++;
  }
  const failed = new Set(await readJson<string[]>(failedPath(o.work), []));
  for (const zip of batch) failed.delete(recordName(zip));
  for (const { zip } of result.failed) failed.add(recordName(zip));
  await writeJson(failedPath(o.work), [...failed].sort());
  if (result.more) await writeJson(cursor, [batch.at(-1), end]);
  else if (after) await rm(cursor, { force: true });
  return result;
}

async function snapshot(work: string, state: PublishState) {
  const ready = await validatedRecords(work);
  if (
    state.published?.some((name) => !ready.has(name)) ||
    state.pending?.names.some((name) => !ready.has(name))
  )
    throw new Blocked(
      "Missing validated Atlas records, restore them before publication or cleanup",
    );
  return ready;
}

export async function publishValidated(o: PublishOptions): Promise<Published> {
  const key = groupKey(o.dataGroup);
  const state = await readState(o.work);
  // Freeze the snapshot before linking. Records are immutable after validation.
  const ready = await snapshot(o.work, state);
  const publishedNames = new Set(state.published);
  const names = [...ready].filter((name) => !publishedNames.has(name));
  const result: Published = {
    outcome: "empty",
    records: ready.size,
  };
  if (!names.length) return result;
  // snapshot verifies that every pending name is still in the validated set.
  if (!o.dryRun && state.pending?.names.length === names.length)
    return {
      ...result,
      outcome: "unchanged",
      cid: state.pending.cid,
      pr: state.pending.pr,
    };

  const path = `counties/${o.state}/${o.county}.json`;
  const page = await o.atlas.page(o.repo, path);
  const published = page?.groups?.[key]?.cid;
  const foreign =
    published && !state.cids.includes(published) ? published : null;
  if (foreign && !o.allowReplace && !o.dryRun)
    throw new Blocked(
      `${o.state}/${o.county} already publishes a ${key} group (${published}) this node did not publish; set publish.allowReplace after deciding how its records carry over`,
    );
  const out = join(o.work, "out");
  const group = join(o.work, "group");
  await rm(out, { recursive: true, force: true });
  await rm(group, { recursive: true, force: true });
  await mkdir(out, { recursive: true });
  await mkdir(group, { recursive: true });
  for (const name of ready)
    await link(join(o.work, "validated", name), join(group, name));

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
    `| records | ${result.records} (${names.length} newly validated) |`,
    `| previous cid | ${state.last ? "`" + state.last.cid + "`" : "none"} |`,
    ...(foreign
      ? [
          `| replaces | \`${foreign}\`, a ${key} group this node did not publish |`,
        ]
      : []),
    `| transform | \`${o.transform}\` |`,
    `| elephant-cli | ${o.cliVersion} |`,
    "",
    "Every record passed `elephant-cli transform` and `elephant-cli validate`. The county CAR also passed validation.",
    ...(o.dryRun
      ? ["", "**Dry run**: nothing was uploaded; do not merge."]
      : []),
  ].join("\n");
  await writeFile(join(out, "pr.md"), `# ${title}\n\n${body}\n`);

  if (o.dryRun) return { ...result, outcome: "dry-run" };
  if (state.pending?.cid === entry.cid) {
    state.pending.names = names;
    await writeJson(join(o.work, "state.json"), state);
    return { ...result, outcome: "unchanged", pr: state.pending.pr };
  }
  if (
    !state.pending &&
    !foreign &&
    (published === entry.cid || state.last?.cid === entry.cid)
  ) {
    // Atlas already has this snapshot, even if GitHub lost the proposal response.
    const pr = state.last?.cid === entry.cid ? state.last.pr : undefined;
    await recordPublished(o, state, names, entry.cid, pr);
    return { ...result, outcome: "unchanged", pr };
  }
  if (!o.atlas.propose) throw Error("Publishing needs a GitHub Atlas client");
  // Credentials (FILEBASE_* or IPFS_API and IPFS_API_TOKEN) come from the
  // node's environment.
  for (const [kind, file] of [
    ["car", car],
    ["tables", join(out, "tables")],
  ]) {
    await o.beforeUpload?.();
    await run(`upload of the ${kind}`, [
      "upload",
      file,
      "--output-json",
      join(out, `upload-${kind}.json`),
    ]);
  }
  // GitHub can merge our commit even if its response never reaches us.
  if (!state.cids.includes(entry.cid)) state.cids.push(entry.cid);
  state.uploaded = result.records;
  await writeJson(join(o.work, "state.json"), state);
  await o.beforeUpload?.();
  const pr = await o.atlas.propose({
    repo: o.repo,
    branch: `mining-node/${key}-${o.state.toLowerCase()}-${o.county}`,
    path,
    content: JSON.stringify(updated, null, 2) + "\n",
    title,
    body,
  });
  state.pending = { pr, cid: entry.cid, names };
  await writeJson(join(o.work, "state.json"), state);
  o.log?.(`${o.county}: proposed ${pr}`);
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
  await snapshot(o.work, state);
  await recordPublished(o, state, pending.names, pending.cid, pending.pr);
  const deleted = pending.names.length;
  o.log?.(`${pending.pr} merged: deleted ${deleted} prepared ZIPs`);
  return { outcome: "deleted", pr: pending.pr, deleted };
}

async function recordPublished(
  o: Pick<PublishOptions, "prepareRoot" | "work">,
  state: PublishState,
  names: string[],
  cid: string,
  pr?: string,
) {
  const runs = new Set<string>();
  for (const name of names) {
    // Only validated filenames of the form <run>-<number>.zip can point back to a run.
    const match = /^([a-zA-Z0-9_-]+)-(\d+\.zip)$/.exec(name);
    if (!match) throw new Blocked("Invalid record name " + name);
    const run = join(o.prepareRoot, match[1]);
    await rm(join(run, "prepared", match[2]), { force: true });
    runs.add(run);
  }
  for (const run of runs) {
    // prepare writes its summary last. An empty directory alone can mean
    // the next ZIP is still being fetched.
    if (!(await stat(join(run, "run.json")).catch(() => null))) continue;
    const left = await list(join(run, "prepared"));
    if (!left.some((n) => n.endsWith(".zip")))
      await rm(run, { recursive: true, force: true });
  }
  state.published = [...(state.published ?? []), ...names];
  state.last = { pr, cid };
  delete state.pending;
  await writeJson(join(o.work, "state.json"), state);
}
