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
import { cleanPublishedFiles, type PublicationStorage } from "./build-space.ts";
import type { Config } from "./config.ts";
import {
  mkdir,
  readFile,
  readdir,
  rename,
  rm,
  stat,
  writeFile,
} from "node:fs/promises";
import { basename, dirname, join } from "node:path";
import { isDeepStrictEqual } from "node:util";
import {
  Blocked,
  uploadGroupArtifacts,
  groupKey,
  keepFree,
  short,
  writeJson,
  readJson,
  type AtlasClient,
  type Cli,
  type CountyPage,
  type GroupEntry,
} from "./mortgage-publish.ts";

export type PublishOptions = PublicationStorage & {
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
export async function listDir(dir: string) {
  try {
    return await readdir(dir);
  } catch (e) {
    const code = (e as NodeJS.ErrnoException).code;
    if (code === "ENOENT" || code === "ENOTDIR") return [];
    throw e;
  }
}

// `rebuilt` counts what went into a base made here, and the changed ZIPs.
export type CarBase = {
  path: string;
  cid: string;
  rebuilt?: { records: number; changes: number };
};

type CarDelta = {
  total: number;
  added: number;
  updated: number;
  unchanged: number;
  preserved: number;
  duplicates?: number;
  outranked?: number;
  protected?: number;
};

type CarTarget = {
  cli: Cli;
  outDir: string;
  state: string;
  county: string;
  fips: string;
  groupKey: string;
  page: CountyPage | null;
};

/** Writes a CAR and checks it. Its tables are up to `exportGroupCar`. */
export async function buildGroupCar(
  o: Pick<CarTarget, "cli" | "outDir" | "state" | "county" | "groupKey"> & {
    /**
     * Names the ZIPs for `hash --input-list`. Deleted when the CAR is written,
     * as it takes some 200 MB for a large county.
     */
    list: string;
    incremental?: {
      identity: string[];
      base?: CarBase;
      // What the CAR must account for, as it replaces its ZIPs: the records in
      // the base and the changed ZIPs.
      inputs?: { records: number; changes: number };
      manifest?: { county: string; group: string };
    };
  },
) {
  const run = async (step: string, args: string[]) => {
    const res = await o.cli(args);
    if (!res.ok) throw Error(`${step} failed: ` + short(res.report));
    return res.report;
  };
  const car = join(o.outDir, `${o.county}-${o.groupKey}.car`);
  const { incremental } = o;
  const rebuilt = incremental?.base?.rebuilt;
  // A later pass may take the CAR above for the published one, so this one
  // gets that name only after its records are accounted for.
  const output = rebuilt
    ? join(dirname(incremental.base!.path), "unchecked.car")
    : car;
  const hash = (await run("hash", [
    "hash",
    "--input-list",
    o.list,
    "--no-output-zip",
    ...(incremental?.identity.flatMap((field) => ["--identity-field", field]) ??
      []),
    ...(incremental?.manifest
      ? [
          "--state",
          o.state,
          "--county",
          incremental.manifest.county,
          "--data-group",
          incremental.manifest.group,
        ]
      : []),
    ...(incremental?.base
      ? [
          "--base-car",
          incremental.base.path,
          "--base-cid",
          incremental.base.cid,
        ]
      : []),
    "--output-csv",
    join(o.outDir, "hash.csv"),
    "--output-car",
    output,
  ])) as {
    identity_fields?: string[];
    base_cid?: string | null;
    car?: { root?: string };
    records?: CarDelta;
    packed?: number;
    properties?: number;
  };
  await rm(o.list, { force: true });
  const report = (await run("validate", [
    "validate",
    output,
    "--output-csv",
    join(o.outDir, "car-validate.csv"),
  ])) as { valid?: boolean; root?: string; data_groups?: number };
  const delta = incremental ? hash?.records : undefined;
  if (incremental) {
    if (
      !delta ||
      !isDeepStrictEqual(hash.identity_fields, incremental.identity) ||
      hash.base_cid !== (incremental.base?.cid ?? null) ||
      !report?.valid ||
      !report.root ||
      report.root !== hash.car?.root ||
      ![
        delta.added,
        delta.updated,
        delta.unchanged,
        delta.preserved,
        delta.total,
      ].every((n) => Number.isSafeInteger(n) && n >= 0) ||
      delta.total === 0 ||
      delta.total !== report.data_groups ||
      delta.total !==
        delta.added + delta.updated + delta.unchanged + delta.preserved
    )
      throw Error(
        "Incremental CAR hash report does not match the requested baseline, identities or validated CAR",
      );
    // The CLI counts by record key. Each input is in the CAR, was replaced by
    // a new one with its key, or is a copy: one with the same facts, or from a
    // source the manifest ranks lower. It refuses any other pair with one key,
    // except a change to a record of unknown source: that one it leaves out as
    // `protected`, which is a loss here.
    const expected = rebuilt ?? incremental.inputs;
    if (expected) {
      const packed = hash.packed ?? 0;
      const changes = Math.min(hash.properties ?? 0, packed);
      if (changes < expected.changes)
        throw new Blocked(
          `The CAR took ${changes} of ${expected.changes} changed records; nothing was published`,
        );
      if (delta.protected)
        throw new Blocked(
          `The CAR leaves out ${delta.protected} changed records, because the source of the records they would replace is unknown; nothing was published`,
        );
      const inputs = expected.records + packed;
      const accounted =
        delta.total +
        delta.updated +
        delta.unchanged +
        (delta.duplicates ?? 0) +
        (delta.outranked ?? 0);
      if (accounted !== inputs)
        throw new Blocked(
          `The CAR accounts for ${accounted} of ${inputs} records; nothing was published`,
        );
    }
  }
  if (rebuilt) await rename(output, car);

  return { car, cid: report?.root, records: delta?.total, delta };
}

/** The date field whose year splits a large CAR into packages, by group key. */
export const PACKAGE_FIELDS: Record<string, string | undefined> = {
  mortgage: "recording_date",
};
// Below this, sending all of it again is cheap enough. One request to Filebase takes 100 GiB.
const PACKAGE_BY_YEAR_GB = 90;

/** How to split the CAR of a group into packages, if it may be split. */
export function packagesOf(
  groupKey: string,
  isSplit: boolean,
  configured: Config["packageByYearGB"],
) {
  const field = PACKAGE_FIELDS[groupKey];
  if (!field) return undefined;
  // Once split, a group stays so: going back would upload everything again.
  if (isSplit) return { field };
  if (configured === false) return undefined;
  return { field, overBytes: (configured ?? PACKAGE_BY_YEAR_GB) * 1e9 };
}

/**
 * Writes the tables of the checked CAR `cid` and its entry on the Atlas page.
 * With `byYear` the entry of a larger CAR names a list of one package per year.
 */
export async function exportGroupCar(
  o: CarTarget & {
    car: string;
    cid?: string;
    byYear?: ReturnType<typeof packagesOf>;
  },
) {
  const { car } = o;
  const tablesDir = join(o.outDir, "tables");
  const atlasPage = join(
    o.outDir,
    "atlas",
    "counties",
    o.state,
    o.county + ".json",
  );
  await mkdir(join(o.outDir, "atlas", "counties", o.state), {
    recursive: true,
  });
  if (o.page)
    await writeFile(atlasPage, JSON.stringify(o.page, null, 2) + "\n");
  const args = [
    "export-tables",
    car,
    "--output",
    tablesDir,
    "--output-json",
    join(o.outDir, "tables-export.json"),
    "--atlas-page",
    atlasPage,
    "--county",
    o.county,
    "--state",
    o.state,
    "--fips",
    o.fips,
  ];
  const { byYear } = o;
  const split = byYear
    ? [
        "--by-year",
        byYear.field,
        ...(byYear.overBytes === undefined
          ? []
          : ["--by-year-over", String(Math.ceil(byYear.overBytes))]),
      ]
    : [];
  const res = await o.cli([...args, ...split]).catch((e) => {
    // A CLI from before packages writes one CAR, as it always did. A group
    // that already has packages must wait for a newer one.
    if (
      byYear?.overBytes === undefined ||
      !String(e).includes("unexpected argument '--by-year'")
    )
      throw e;
    return o.cli(args);
  });
  if (!res.ok) throw Error("export-tables failed: " + short(res.report));
  const updated = JSON.parse(await readFile(atlasPage, "utf8")) as CountyPage;
  if (o.page?.groups) {
    for (const [otherKey, otherEntry] of Object.entries(o.page.groups)) {
      if (otherKey === o.groupKey) continue;
      if (!isDeepStrictEqual(updated.groups?.[otherKey], otherEntry))
        throw Error(`export-tables altered unrelated Atlas group ${otherKey}`);
    }
  }
  const entry = updated.groups?.[o.groupKey];
  if (!entry?.cid) throw Error(`export-tables wrote no ${o.groupKey} group`);
  // The page names the list of the packages then, not the CAR.
  const report = res.report as {
    car_root?: string;
    packages?: Record<string, { root: string; records: number }>;
  } | null;
  const packages = byYear && report?.packages;
  const cid = packages ? report.car_root : entry.cid;
  if (!cid || (o.cid && cid !== o.cid))
    throw Error("export-tables changed the validated CAR root");
  return { tablesDir, updated, entry, cid, packages };
}

export function formatGroupPr(o: {
  state: string;
  county: string;
  fips: string;
  dataGroup: string;
  groupKey: string;
  sourceLabel: string;
  entry: GroupEntry;
  packages?: Record<string, { root: string; records: number }>;
  totalRecords: number;
  deltaNote: string;
  previousCid?: string;
  foreignCid?: string | null;
  metaRows: [string, string][];
  cliVersion: string;
  dryRun: boolean;
}) {
  const title = `${o.state}/${o.county}: ${o.groupKey} group, ${o.totalRecords} records`;
  const body = [
    `${o.dataGroup} group for ${o.county}, ${o.state} (FIPS ${o.fips}), published by the mining node from ${o.sourceLabel}.`,
    "",
    "| | |",
    "| --- | --- |",
    `| groups.${o.groupKey} cid | \`${o.entry.cid}\` |`,
    ...Object.entries(o.packages ?? {}).map(
      ([name, { root, records }]) =>
        `| package ${name} | \`${root}\`, ${records} records |`,
    ),
    `| tables | \`${o.entry.tables}\` |`,
    `| schema | \`${o.entry.schema}\` |`,
    `| records | ${o.totalRecords} (${o.deltaNote}) |`,
    `| previous cid | ${o.previousCid ? "`" + o.previousCid + "`" : "none"} |`,
    ...(o.foreignCid
      ? [
          `| replaces | \`${o.foreignCid}\`, a ${o.groupKey} group this node did not publish |`,
        ]
      : []),
    ...o.metaRows.map(([k, v]) => `| ${k} | \`${v}\` |`),
    `| elephant-cli | ${o.cliVersion} |`,
    "",
    "Every record passed `elephant-cli transform` and `elephant-cli validate`. The county CAR also passed validation.",
    ...(o.packages
      ? [
          "",
          "The county CAR is large, so it is published as one package per year. The `cid` is the list of them, and the tables hold the records of all.",
        ]
      : []),
    ...(o.dryRun
      ? ["", "**Dry run**: nothing was uploaded; do not merge."]
      : []),
  ].join("\n");
  return { title, body };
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
  for (const run of await listDir(prepareRoot)) {
    const dir = join(prepareRoot, run, "prepared");
    for (const name of await listDir(dir))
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
    (await listDir(join(work, "validated"))).filter((name) =>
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

/** Count prepared ZIPs not yet validated or recorded as failed. */
export async function pendingTransforms(prepareRoot: string, work: string) {
  const zips = await preparedZips(prepareRoot);
  if (!zips.length) return 0;
  const validated = await validatedRecords(work);
  const failed = new Set(await readJson<string[]>(failedPath(work), []));
  return zips.filter((z) => {
    const name = recordName(z);
    return !validated.has(name) && !failed.has(name);
  }).length;
}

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
  const list = join(out, "inputs.tsv");
  await rm(out, { recursive: true, force: true });
  await mkdir(out, { recursive: true });
  await writeFile(
    list,
    [...ready]
      .map((name) => `${name}\t${join(o.work, "validated", name)}\n`)
      .join(""),
  );

  const target = {
    cli: keepFree(o.cli, o),
    outDir: out,
    state: o.state,
    county: o.county,
    fips: o.fips,
    groupKey: key,
    page,
  };
  const { car, cid } = await buildGroupCar({ ...target, list });
  const {
    tablesDir,
    updated,
    entry,
    cid: root,
  } = await exportGroupCar({ ...target, car, cid });
  result.cid = root;

  const { title, body } = formatGroupPr({
    state: o.state,
    county: o.county,
    fips: o.fips,
    dataGroup: o.dataGroup,
    groupKey: key,
    sourceLabel: "elephant-cli prepare runs",
    entry,
    totalRecords: result.records,
    deltaNote: `${names.length} newly validated`,
    previousCid: state.last?.cid,
    foreignCid: foreign,
    metaRows: [["transform", o.transform]],
    cliVersion: o.cliVersion,
    dryRun: o.dryRun,
  });
  await writeFile(join(out, "pr.md"), `# ${title}\n\n${body}\n`);

  if (o.dryRun) return { ...result, outcome: "dry-run" };
  if (state.pending?.cid === root) {
    state.pending.names = names;
    await writeJson(join(o.work, "state.json"), state);
    return { ...result, outcome: "unchanged", pr: state.pending.pr };
  }
  if (
    !state.pending &&
    !foreign &&
    (published === root || state.last?.cid === root)
  ) {
    // Atlas already has this snapshot, even if GitHub lost the proposal response.
    const pr = state.last?.cid === root ? state.last.pr : undefined;
    await recordPublished(o, state, names, root, pr);
    return { ...result, outcome: "unchanged", pr };
  }
  if (!o.atlas.propose) throw Error("Publishing needs a GitHub Atlas client");
  await uploadGroupArtifacts({
    context: o.county + "." + key,
    cli: o.cli,
    car,
    tablesDir,
    outDir: out,
    beforeUpload: o.beforeUpload,
    limitUpload: o.limitUpload,
    signal: o.signal,
  });
  // GitHub can merge our commit even if its response never reaches us.
  if (!state.cids.includes(root)) state.cids.push(root);
  state.uploaded = result.records;
  await writeJson(join(o.work, "state.json"), state);
  await o.beforeUpload?.();
  const pr = await o.atlas.propose({
    repo: o.repo,
    branch: `mining-node/${key}-${o.state.toLowerCase()}-${o.county}`,
    path,
    group: key,
    content: JSON.stringify(updated, null, 2) + "\n",
    title,
    body,
  });
  state.pending = { pr, cid: root, names };
  await writeJson(join(o.work, "state.json"), state);
  if (o.cleanBuildFiles !== false) await cleanPublishedFiles(out);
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
    const left = await listDir(join(run, "prepared"));
    if (!left.some((n) => n.endsWith(".zip")))
      await rm(run, { recursive: true, force: true });
  }
  state.published = [...(state.published ?? []), ...names];
  state.last = { pr, cid };
  delete state.pending;
  await writeJson(join(o.work, "state.json"), state);
}
