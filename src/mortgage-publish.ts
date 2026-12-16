// A county's Mortgage group for Atlas, built from the document archive by the
// Elephant CLI running the shared mortgage package (county-scripts
// dist/mortgage.zip). The package OCRs each PDF itself; the node only prepares
// one input per document and drives the CLI:
//
//   package (per loan: transform, validate, hash, self-verify)
//   -> hash (every loan into one county CAR) -> validate (the CAR)
//   -> export-tables (tables and the Atlas page entry)
//   -> upload (CAR and tables) -> Atlas pull request
//
// Upload and the pull request go through injectable clients and are skipped
// in a dry run. Per-loan progress is kept on disk beside the outputs it
// indexes (state.json), so a restart resumes where it stopped.
//
// The CLI runner, the build-validate-hash-export chain, the Atlas page lookup
// and replace guard, the package loader and the held-loan report follow
// Aya's draft (elephant-xyz/mining-node#7).
import { execFile } from "node:child_process";
import { createHash } from "node:crypto";
import {
  mkdir,
  open,
  readFile,
  rename,
  rm,
  stat,
  writeFile,
} from "node:fs/promises";
import { join } from "node:path";
import { promisify } from "node:util";
import AdmZip from "adm-zip";

// ---- Clients ---------------------------------------------------------------

// A publish that cannot go on without a person: a missing token or package,
// or a mortgage group on the Atlas page this node did not publish.
export class Blocked extends Error {}

// One Elephant CLI command with --json: its parsed report, and whether it
// succeeded (exit 0). Exit 1 is a failed check with a report; anything else
// means the command could not run.
export type Cli = (args: string[]) => Promise<{ ok: boolean; report: unknown }>;
export function elephantCli(binary = "elephant-cli"): Cli {
  const run = promisify(execFile);
  return async (args) => {
    try {
      const { stdout } = await run(binary, ["--json", ...args], {
        maxBuffer: 256 * 1024 * 1024,
        timeout: 3600000,
      });
      return { ok: true, report: JSON.parse(stdout) };
    } catch (e) {
      const error = e as { code?: number; stdout?: string; stderr?: string };
      if (error.code === 1 && error.stdout) {
        try {
          return { ok: false, report: JSON.parse(error.stdout) };
        } catch {}
      }
      throw Error(
        `elephant-cli ${args[0]} could not run: ${String(error.stderr || e).slice(0, 300)}`,
      );
    }
  };
}

export type GroupEntry = {
  cid: string;
  schema: string;
  tables: string;
  car?: string;
};
export type CountyPage = {
  county: string;
  state: string;
  fips: string;
  groups: Record<string, GroupEntry>;
};
// Sends the county CAR and the tables to IPFS (Filebase) and checks them.
export type Uploader = {
  upload(path: string, kind: "car" | "tables"): Promise<unknown>;
};
// Reads a county's Atlas page and opens or updates its pull request.
export type AtlasClient = {
  page(repo: string, path: string): Promise<CountyPage | null>;
  propose(o: {
    repo: string;
    branch: string;
    path: string;
    content: string;
    title: string;
    body: string;
  }): Promise<string>;
};

// `elephant-cli upload`; its credentials (FILEBASE_* or IPFS_API and
// IPFS_API_TOKEN) come from the node's environment.
export function cliUploader(cli: Cli, out: string): Uploader {
  return {
    async upload(path, kind) {
      const r = await cli([
        "upload",
        path,
        "--output-json",
        join(out, `upload-${kind}.json`),
      ]);
      if (!r.ok)
        throw Error(
          `upload of the ${kind} failed: ` +
            JSON.stringify(r.report).slice(0, 300),
        );
      return r.report;
    },
  };
}

// The public Atlas page, read without a token.
export async function publicPage(
  repo: string,
  path: string,
  send: typeof fetch = fetch,
): Promise<CountyPage | null> {
  const res = await send(
    `https://raw.githubusercontent.com/${repo}/main/${path}`,
    {
      signal: AbortSignal.timeout(30000),
    },
  );
  if (res.status === 404) return null;
  if (!res.ok) throw Error(`Atlas page ${path}: HTTP ${res.status}`);
  return (await res.json()) as CountyPage;
}

// GitHub REST: one branch per county, one ready-for-review pull request,
// updated in place by later publishes. People review and merge it.
export function githubAtlas(
  token: string,
  send: typeof fetch = fetch,
): AtlasClient {
  async function api(path: string, init: RequestInit = {}) {
    const res = await send("https://api.github.com" + path, {
      ...init,
      headers: {
        accept: "application/vnd.github+json",
        authorization: "Bearer " + token,
        "x-github-api-version": "2022-11-28",
        ...(init.body ? { "content-type": "application/json" } : {}),
      },
      signal: AbortSignal.timeout(30000),
    });
    if (res.status === 404) return null;
    if (!res.ok)
      throw Error(`GitHub ${init.method ?? "GET"} ${path}: HTTP ${res.status}`);
    return res.status === 204 ? {} : await res.json();
  }
  return {
    page: (repo, path) => publicPage(repo, path, send),
    async propose({ repo, branch, path, content, title, body }) {
      const meta = await api(`/repos/${repo}`);
      if (!meta) throw Error("Atlas repository not found: " + repo);
      const base: string = meta.default_branch;
      const head = await api(`/repos/${repo}/git/ref/heads/${base}`);
      const owner = repo.split("/")[0];
      const [open] =
        (await api(
          `/repos/${repo}/pulls?state=open&head=${owner}:${encodeURIComponent(branch)}`,
        )) ?? [];
      const ref = await api(`/repos/${repo}/git/ref/heads/${branch}`);
      if (!ref)
        await api(`/repos/${repo}/git/refs`, {
          method: "POST",
          body: JSON.stringify({
            ref: "refs/heads/" + branch,
            sha: head.object.sha,
          }),
        });
      else if (!open)
        // A merged or closed earlier proposal: start again from the base.
        await api(`/repos/${repo}/git/refs/heads/${branch}`, {
          method: "PATCH",
          body: JSON.stringify({ sha: head.object.sha, force: true }),
        });
      const file = await api(
        `/repos/${repo}/contents/${path}?ref=${encodeURIComponent(branch)}`,
      );
      await api(`/repos/${repo}/contents/${path}`, {
        method: "PUT",
        body: JSON.stringify({
          message: title,
          content: Buffer.from(content).toString("base64"),
          branch,
          ...(file?.sha ? { sha: file.sha } : {}),
        }),
      });
      if (open) {
        await api(`/repos/${repo}/pulls/${open.number}`, {
          method: "PATCH",
          body: JSON.stringify({ title, body }),
        });
        return open.html_url as string;
      }
      const pr = await api(`/repos/${repo}/pulls`, {
        method: "POST",
        body: JSON.stringify({ title, body, head: branch, base, draft: false }),
      });
      return pr.html_url as string;
    },
  };
}

// ---- The mortgage package --------------------------------------------------

export type Seed = { parcel: string; address: string } | { held: string };
export type MortgagePackage = {
  version: string;
  seed(
    record: Record<string, unknown> & {
      instrumentNumber: string;
      county: string;
    },
    parcelIdentifier?: (printed: string) => string | null,
  ): Seed;
};
export type LoadedPackage = {
  pkg: MortgagePackage;
  handlerPath: string; // the verified handler.js, for `elephant-cli package`
  sha256: string;
};

// The package ZIP, checked against its pinned sha256, imported for `seed` and
// written out as the handler file the CLI runs (the same bytes).
export async function loadMortgagePackage(
  source: { packagePath: string; sha256: string },
  work: string,
): Promise<LoadedPackage> {
  const bytes = await readFile(source.packagePath);
  if (createHash("sha256").update(bytes).digest("hex") !== source.sha256)
    throw Error("Mortgage package SHA256 mismatch");
  const entries = new AdmZip(bytes).getEntries();
  if (entries.length !== 1 || entries[0].entryName !== "handler.js")
    throw Error("The mortgage package must contain only handler.js");
  const code = entries[0].getData();
  const pkg = (await import(
    "data:text/javascript;base64," + code.toString("base64")
  )) as MortgagePackage;
  if (typeof pkg.seed !== "function" || typeof pkg.version !== "string")
    throw Error("The mortgage package does not export seed() and version");
  await mkdir(work, { recursive: true });
  const handlerPath = join(work, `handler-${source.sha256}.js`);
  await writeFile(handlerPath, code);
  return { pkg, handlerPath, sha256: source.sha256 };
}

// ---- The archive -----------------------------------------------------------

type Store = {
  get(key: string): Promise<Buffer | null>;
  list(prefix: string): AsyncIterable<string>;
};
type Manifest = {
  requestIdentifier: string;
  instrumentNumber: string;
  recordDate: string;
  state: string;
  county: string;
  sourceUrl?: string;
  contentType: string;
  objectKey?: string;
  sha256?: string;
  files?: { key: string; sha256: string }[];
  clerk?: Record<string, unknown>;
  [key: string]: unknown;
};
export type Doc = {
  key: string; // <year>-<instrument>, unique in the county
  pdf: { key: string; sha256: string };
  loan: {
    instrumentNumber: string;
    requestIdentifier: string;
    recordDate: string;
    state: string;
    county: string;
    sourceUrl?: string;
  };
  printedParcel: string | null; // from the clerk index, when it has one
  printedAddress: string | null;
};
export type Held = { key: string; reason: string };

const text = (v: unknown) =>
  typeof v === "string" && v.trim() ? v.trim() : null;

// Every archived document of the county that has a PDF: the stored PDF, or
// the PDF merged from its page images. Page sets without one are held.
export async function collectDocuments(
  store: Store,
  state: string,
  county: string,
) {
  const docs: Doc[] = [];
  const held: Held[] = [];
  for await (const name of store.list(`documents/${state}/${county}/`)) {
    if (!name.endsWith("/index.json")) continue;
    const base = name.slice(0, -"index.json".length);
    const key = base.split("/").slice(-3, -1).join("-");
    let m: Manifest;
    try {
      m = JSON.parse((await store.get(name))!.toString());
    } catch {
      held.push({ key, reason: "unreadable index.json" });
      continue;
    }
    let pdf: Doc["pdf"] | null = null;
    if (m.contentType === "application/pdf") {
      const f = m.files?.[0] ?? { key: m.objectKey!, sha256: m.sha256! };
      if (f.key && f.sha256) pdf = { key: f.key, sha256: f.sha256 };
    } else {
      const merged = await store.get(base + "merged.json");
      if (merged) {
        const r = JSON.parse(merged.toString());
        if (r.key && r.sha256) pdf = { key: r.key, sha256: r.sha256 };
      }
    }
    if (!pdf) {
      held.push({ key, reason: "no PDF (page set not merged yet)" });
      continue;
    }
    const clerk = m.clerk ?? {};
    docs.push({
      key,
      pdf,
      loan: {
        instrumentNumber: m.instrumentNumber,
        requestIdentifier: m.requestIdentifier,
        recordDate: m.recordDate,
        state: m.state,
        county: m.county,
        ...(m.sourceUrl ? { sourceUrl: m.sourceUrl } : {}),
      },
      printedParcel:
        text(clerk.parcelIdentifier) ??
        text(clerk.pin) ??
        text(m.parcelIdentifier) ??
        text(m.pin),
      printedAddress: text(clerk.propertyAddress) ?? text(m.propertyAddress),
    });
  }
  docs.sort((a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : 0));
  return { docs, held };
}

// The package's seed for a document from its clerk index: a parcel and the
// printed address, or why the loan goes out without one (Seedless).
export function seedFor(
  doc: Doc,
  pkg: MortgagePackage,
  parcelRule?: (printed: string) => string | null,
): Seed {
  return pkg.seed(
    {
      instrumentNumber: doc.loan.instrumentNumber,
      county: doc.loan.county,
      parcel_id: doc.printedParcel,
      property_address: doc.printedAddress,
    },
    parcelRule,
  );
}

// ---- Durable progress ------------------------------------------------------

type LoanState = {
  input: string;
  cid?: string;
  seeded?: boolean;
  error?: string;
};
export type Progress = {
  plan?: { docSetHash: string; keys: string[]; inputs: Record<string, string> };
  loans: Record<string, LoanState>;
};
export type Last = {
  at: number;
  cid: string;
  loans: number;
  docSetHash: string;
  keys?: string[];
  pr?: string;
};

async function readJson<T>(path: string, fallback: T): Promise<T> {
  try {
    return JSON.parse(await readFile(path, "utf8")) as T;
  } catch (e) {
    if ((e as NodeJS.ErrnoException).code === "ENOENT") return fallback;
    throw e;
  }
}
async function writeJson(path: string, value: unknown) {
  const tmp = path + ".tmp";
  await writeFile(tmp, JSON.stringify(value, null, 1) + "\n");
  await rename(tmp, path);
}
const exists = (path: string) =>
  stat(path).then(
    () => true,
    () => false,
  );
const sha = (data: string | Buffer) =>
  createHash("sha256").update(data).digest("hex");

// One run at a time per county (the node and the command line share the
// work directory). A lock left by a process that died is taken over.
export async function lock(work: string) {
  await mkdir(work, { recursive: true });
  const path = join(work, ".lock");
  for (let i = 0; i < 2; i++) {
    try {
      const f = await open(path, "wx");
      await f.write(String(process.pid));
      await f.close();
      return () => rm(path, { force: true });
    } catch (e) {
      if ((e as NodeJS.ErrnoException).code !== "EEXIST") throw e;
      const pid = Number(await readFile(path, "utf8").catch(() => "0"));
      let alive = false;
      try {
        alive = pid > 0 && pid !== process.pid && process.kill(pid, 0);
      } catch {}
      if (alive) throw Error("Another publish is running (pid " + pid + ")");
      await rm(path, { force: true });
    }
  }
  throw Error("Cannot lock " + work);
}

// ---- The stage ---------------------------------------------------------------

export type Options = {
  state: string;
  county: string;
  fips: string;
  work: string; // data/publish/<county>
  store: Store;
  mortgage: LoadedPackage;
  cli: Cli;
  parcelRule?: (printed: string) => string | null;
  concurrency?: number;
  timeoutMs?: number;
  log?: (line: string) => void;
};

// Lists the archive, decides each loan's input and the document set hash.
// Loans whose input changed are rebuilt; the rest keep their outputs.
export async function plan(o: Options) {
  const { docs, held } = await collectDocuments(o.store, o.state, o.county);
  const inputs: Record<string, string> = {};
  let seeded = 0;
  for (const doc of docs) {
    const seed = seedFor(doc, o.mortgage.pkg, o.parcelRule);
    if ("parcel" in seed) seeded++;
    inputs[doc.key] = sha(
      JSON.stringify({
        pdf: doc.pdf.sha256,
        loan: doc.loan,
        seed,
        pkg: o.mortgage.sha256,
      }),
    );
  }
  const keys = docs.map((d) => d.key);
  const docSetHash = sha(keys.map((k) => k + " " + inputs[k]).join("\n"));
  const progress = await readJson<Progress>(join(o.work, "state.json"), {
    loans: {},
  });
  progress.plan = { docSetHash, keys, inputs };
  await mkdir(o.work, { recursive: true });
  await writeJson(join(o.work, "state.json"), progress);
  await writeJson(join(o.work, "held.json"), held);
  return { docSetHash, documents: docs.length, seeded, held: held.length };
}

async function prepareInput(o: Options, doc: Doc, dir: string) {
  await rm(dir, { recursive: true, force: true });
  await mkdir(join(dir, "captures"), { recursive: true });
  const bytes = await o.store.get(doc.pdf.key);
  if (!bytes || sha(bytes) !== doc.pdf.sha256)
    throw Error("archived PDF missing or not matching its receipt");
  await writeFile(join(dir, "captures", "document.pdf"), bytes);
  await writeFile(
    join(dir, "captures", "receipt.json"),
    JSON.stringify({
      fips: o.fips,
      loans: [{ ...doc.loan, document: "document" }],
    }),
  );
  // The document first: it is what the source URL returns.
  await writeFile(
    join(dir, "captures.json"),
    JSON.stringify({
      ...(doc.loan.sourceUrl ? { sourceUrl: doc.loan.sourceUrl } : {}),
      captures: [
        { name: "document", path: "captures/document.pdf" },
        { name: "receipt", path: "captures/receipt.json" },
      ],
    }),
  );
  const seed = seedFor(doc, o.mortgage.pkg, o.parcelRule);
  if ("parcel" in seed) {
    await writeFile(
      join(dir, "parcel.json"),
      JSON.stringify({ parcel_identifier: seed.parcel }),
    );
    await writeFile(
      join(dir, "address.json"),
      JSON.stringify({ unnormalized_address: seed.address }),
    );
  }
  return "parcel" in seed;
}

// Packages up to `limit` loans that are not built for their current input,
// `concurrency` at a time, saving progress after each. Failed loans are not
// retried until their input changes.
export async function buildLoans(o: Options, limit = Infinity) {
  const path = join(o.work, "state.json");
  const progress = await readJson<Progress>(path, { loans: {} });
  if (!progress.plan) throw Error("No plan: run plan() first");
  const { keys, inputs } = progress.plan;
  const todo: string[] = [];
  for (const key of keys) {
    const s = progress.loans[key];
    const built =
      s?.input === inputs[key] &&
      (s.error || (await exists(join(o.work, "loans", key, "hashed.zip"))));
    if (!built) todo.push(key);
  }
  const batch = todo.slice(0, limit);
  const docs = new Map(
    (await collectDocuments(o.store, o.state, o.county)).docs.map((d) => [
      d.key,
      d,
    ]),
  );
  let next = 0;
  let saving = Promise.resolve();
  const worker = async () => {
    while (next < batch.length) {
      const key = batch[next++];
      const doc = docs.get(key);
      const state: LoanState = { input: inputs[key] };
      try {
        if (!doc) throw Error("document left the archive");
        const input = join(o.work, "inputs", key);
        const out = join(o.work, "loans", key);
        state.seeded = await prepareInput(o, doc, input);
        await rm(out, { recursive: true, force: true });
        const r = await o.cli([
          "package",
          "--input-dir",
          input,
          "--handler",
          o.mortgage.handlerPath,
          "--data-group",
          "Mortgage",
          "--embed-captures",
          "--timeout-ms",
          String(o.timeoutMs ?? 300000),
          "--output-dir",
          out,
        ]);
        const report = r.report as {
          property_cid?: string;
          group_cid?: string;
          error?: unknown;
        };
        if (!r.ok)
          throw Error(
            "package failed: " + JSON.stringify(report).slice(0, 300),
          );
        state.cid = report.property_cid ?? report.group_cid;
        await rm(input, { recursive: true, force: true });
        o.log?.(`${key}: ${state.seeded ? "seeded" : "seedless"} ${state.cid}`);
      } catch (e) {
        state.error = String(e instanceof Error ? e.message : e).slice(0, 300);
        o.log?.(`${key}: ${state.error}`);
      }
      progress.loans[key] = state;
      saving = saving.then(() => writeJson(path, progress));
      await saving;
    }
  };
  await Promise.all(
    Array.from({ length: Math.min(o.concurrency ?? 1, batch.length) }, worker),
  );
  let ok = 0;
  for (const key of keys) {
    const s = progress.loans[key];
    if (s?.input === inputs[key] && !s.error) ok++;
  }
  return {
    built: batch.length,
    pending: todo.length - batch.length,
    ok,
    failed: keys.length - ok - (todo.length - batch.length),
  };
}

// A loan's hashed ZIP as a property directory `hash` can take again: every
// link to a block of the ZIP ({"/": "<cid>"}) points at its file instead
// ({"/": "./<cid>.json"}). Re-hashing gives the same CIDs. `hash` cannot read
// a linked group from the hashed ZIP itself (a group too big for one packed
// block, as with a long embedded PDF), so every loan goes through this.
async function unhash(zip: string, dir: string) {
  const entries = new AdmZip(zip).getEntries().filter((e) => !e.isDirectory);
  const names = new Set(entries.map((e) => e.entryName.split("/").at(-1)));
  const relink = (value: unknown): unknown => {
    if (Array.isArray(value)) return value.map(relink);
    if (!value || typeof value !== "object") return value;
    const keys = Object.keys(value);
    const link = (value as Record<string, unknown>)["/"];
    if (
      keys.length === 1 &&
      typeof link === "string" &&
      names.has(link + ".json")
    )
      return { "/": "./" + link + ".json" };
    return Object.fromEntries(
      Object.entries(value).map(([k, v]) => [k, relink(v)]),
    );
  };
  await mkdir(dir, { recursive: true });
  for (const entry of entries) {
    const name = entry.entryName.split("/").at(-1)!;
    const data = entry.getData();
    await writeFile(
      join(dir, name),
      name.endsWith(".json")
        ? JSON.stringify(relink(JSON.parse(data.toString())))
        : data,
    );
  }
}

// Field completion of the loans in one package's hashed ZIP: for each loan
// field, the share of loans with a value. Best effort: an output this does
// not recognise counts no loans.
function loanFields(zip: string) {
  const loans: Record<string, unknown>[] = [];
  for (const entry of new AdmZip(zip).getEntries()) {
    if (!entry.entryName.endsWith(".json")) continue;
    let block: {
      entities?: Record<string, Record<string, unknown>>;
      relationships?: Record<string, unknown>;
    };
    try {
      block = JSON.parse(entry.getData().toString());
    } catch {
      continue;
    }
    const links = block?.relationships?.loan_has_address;
    if (!block.entities || !links) continue;
    for (const link of [links].flat() as { from?: string }[])
      if (link?.from && block.entities[link.from])
        loans.push(block.entities[link.from]);
  }
  return loans;
}

export type Summary = {
  documents: number;
  loans: number;
  seeded: number;
  seedless: number;
  held: number;
  failed: number;
  failures: Record<string, number>; // reason -> loans
  completion: Record<string, number>; // loan field -> share with a value
};

// Hashes every built loan into one county CAR, validates it and exports the
// tables and the Atlas page entry. `page` is the county's current Atlas page.
export async function assemble(o: Options, page: CountyPage | null) {
  const progress = await readJson<Progress>(join(o.work, "state.json"), {
    loans: {},
  });
  if (!progress.plan) throw Error("No plan: run plan() first");
  const out = join(o.work, "out");
  const county = join(o.work, "county");
  await rm(out, { recursive: true, force: true });
  await rm(county, { recursive: true, force: true });
  await mkdir(county, { recursive: true });
  const summary: Summary = {
    documents: progress.plan.keys.length,
    loans: 0,
    seeded: 0,
    seedless: 0,
    held: (await readJson<Held[]>(join(o.work, "held.json"), [])).length,
    failed: 0,
    failures: {},
    completion: {},
  };
  const keys: string[] = [];
  const fields: Record<string, number> = {};
  let read = 0;
  for (const key of progress.plan.keys) {
    const s = progress.loans[key];
    const zip = join(o.work, "loans", key, "hashed.zip");
    if (
      s?.input !== progress.plan.inputs[key] ||
      s.error ||
      !(await exists(zip))
    ) {
      summary.failed++;
      const reason = (s?.error ?? "not built").replace(/\d{4,}/g, "#");
      summary.failures[reason] = (summary.failures[reason] ?? 0) + 1;
      continue;
    }
    keys.push(key);
    summary.loans++;
    if (s.seeded) summary.seeded++;
    else summary.seedless++;
    await unhash(zip, join(county, key));
    for (const loan of loanFields(zip)) {
      read++;
      for (const [field, value] of Object.entries(loan))
        if (value !== null && value !== "" && field !== "request_identifier")
          fields[field] = (fields[field] ?? 0) + 1;
    }
  }
  for (const [field, n] of Object.entries(fields))
    summary.completion[field] = Math.round((n / read) * 1000) / 1000;
  await mkdir(out, { recursive: true });
  if (!keys.length) return { summary, keys, car: null };

  const car = join(out, `${o.county}-mortgage.car`);
  const run = async (step: string, args: string[]) => {
    const r = await o.cli(args);
    if (!r.ok)
      throw Error(`${step} failed: ` + JSON.stringify(r.report).slice(0, 300));
    return r.report;
  };
  await run("hash", [
    "hash",
    county,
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
  const group = updated.groups?.mortgage;
  if (!group?.cid) throw Error("export-tables wrote no mortgage group");
  await writeJson(join(out, "summary.json"), summary);
  return {
    summary,
    keys,
    car,
    tables: join(out, "tables"),
    atlasPage,
    page: updated,
    group,
  };
}

export type Assembled = Awaited<ReturnType<typeof assemble>>;

export function delta(keys: string[], last?: Last) {
  if (!last) return { loans: keys.length, added: keys.length, removed: 0 };
  const before = new Set(last.keys ?? []);
  const now = new Set(keys);
  return {
    loans: keys.length - last.loans,
    added: last.keys ? keys.filter((k) => !before.has(k)).length : null,
    removed: last.keys ? [...before].filter((k) => !now.has(k)).length : null,
  };
}

export function pullRequest(
  o: { state: string; county: string; fips: string; dryRun: boolean },
  a: Assembled & { group: GroupEntry },
  pkg: { version: string; sha256: string },
  last?: Last,
  replaces: string | null = null,
) {
  const d = delta(a.keys, last);
  const sign = (n: number | null) =>
    n === null ? "n/a" : n >= 0 ? "+" + n : String(n);
  const s = a.summary;
  const pct = (n: number) => Math.round(n * 1000) / 10 + "%";
  const completion = Object.entries(s.completion)
    .sort(([a], [b]) => (a < b ? -1 : 1))
    .map(([f, v]) => `| ${f} | ${pct(v)} |`);
  const failures = Object.entries(s.failures)
    .sort((a, b) => b[1] - a[1])
    .slice(0, 5)
    .map(([r, n]) => `- ${n} × ${r}`);
  const title = `${o.state}/${o.county}: mortgage group, ${s.loans} loans`;
  const body = [
    `Mortgage group for ${o.county}, ${o.state} (FIPS ${o.fips}), published by the mining node.`,
    "",
    "| | |",
    "| --- | --- |",
    `| groups.mortgage cid | \`${a.group.cid}\` |`,
    `| tables | \`${a.group.tables}\` |`,
    `| schema | \`${a.group.schema}\` |`,
    `| loans | ${s.loans} (${s.seeded} with a parcel, ${s.seedless} Seedless) |`,
    `| delta vs last publish | ${sign(d.loans)} loans (${sign(d.added)} added, ${d.removed === null ? "n/a" : "-" + d.removed} removed) |`,
    `| previous cid | ${last ? "`" + last.cid + "`" : "none"} |`,
    ...(replaces
      ? [
          `| replaces | \`${replaces}\`, a mortgage group this node did not publish |`,
        ]
      : []),
    `| archived documents | ${s.documents} (+${s.held} held without a PDF) |`,
    `| not published | ${s.failed} |`,
    `| mortgage package | ${pkg.version} (\`${pkg.sha256.slice(0, 12)}\`) |`,
    "",
    "Accuracy summary: loan field completion (share of loans with a value; not checked against ground truth).",
    "",
    "| field | loans with a value |",
    "| --- | --- |",
    ...completion,
    ...(failures.length
      ? ["", "Top reasons a loan was left out:", "", ...failures]
      : []),
    "",
    "The county CAR passed `elephant-cli validate`; every loan passed `elephant-cli package`.",
    ...(o.dryRun
      ? ["", "**Dry run**: nothing was uploaded; do not merge."]
      : []),
  ].join("\n");
  return { title, body };
}

// The whole stage for one county, for the command line and tests. The node
// runs the same steps as separate durable phases (mortgage-publisher.ts).
export async function publishCounty(
  o: Options & {
    repo: string;
    dryRun: boolean;
    allowReplace?: boolean;
    last?: Last;
    lastBuild?: { docSetHash: string; cid: string };
    uploader?: Uploader;
    atlas: Pick<AtlasClient, "page"> & Partial<Pick<AtlasClient, "propose">>;
  },
) {
  const release = await lock(o.work);
  try {
    const planned = await plan(o);
    if (
      o.lastBuild?.docSetHash === planned.docSetHash &&
      (o.dryRun || o.last?.cid === o.lastBuild.cid)
    )
      return { outcome: "unchanged" as const, planned };
    await buildLoans(o);
    return { planned, ...(await finish(o)) };
  } finally {
    await release();
  }
}

// After the loans are built: county CAR, checks, then (unless a dry run)
// upload and the Atlas pull request.
export type Finished = {
  outcome: "empty" | "unchanged" | "dry-run" | "published";
  summary: Summary;
  cid?: string;
  loans?: number;
  keys?: string[];
  pr?: string;
  out?: string;
};
export async function finish(
  o: Options & {
    repo: string;
    dryRun: boolean;
    allowReplace?: boolean;
    last?: Last;
    uploader?: Uploader;
    atlas: Pick<AtlasClient, "page"> & Partial<Pick<AtlasClient, "propose">>;
  },
): Promise<Finished> {
  const path = `counties/${o.state}/${o.county}.json`;
  const page = await o.atlas.page(o.repo, path);
  const published = page?.groups?.mortgage?.cid;
  const foreign = published && published !== o.last?.cid ? published : null;
  // A dry run only reports it: nothing is replaced without a publish.
  if (foreign && !o.allowReplace && !o.dryRun)
    throw new Blocked(
      `${o.state}/${o.county} already publishes a mortgage group (${published}) this node did not publish; set publish.allowReplace after deciding how its loans carry over`,
    );
  const a = await assemble(o, page);
  if (!a.car || !a.group)
    return { outcome: "empty" as const, summary: a.summary };
  const pr = pullRequest(
    o,
    { ...a, group: a.group },
    { version: o.mortgage.pkg.version, sha256: o.mortgage.sha256 },
    o.last,
    foreign,
  );
  const out = join(o.work, "out");
  await writeFile(join(out, "pr.md"), `# ${pr.title}\n\n${pr.body}\n`);
  const build = { cid: a.group.cid, loans: a.summary.loans, keys: a.keys };
  if (o.last?.cid === a.group.cid)
    return { outcome: "unchanged" as const, summary: a.summary, ...build };
  if (o.dryRun)
    return { outcome: "dry-run" as const, summary: a.summary, ...build, out };
  if (!o.uploader || !o.atlas.propose)
    throw Error("Publishing needs an uploader and an Atlas client");
  await o.uploader.upload(a.car, "car");
  await o.uploader.upload(a.tables!, "tables");
  const url = await o.atlas.propose({
    repo: o.repo,
    branch: `mining-node/mortgage-${o.state.toLowerCase()}-${o.county}`,
    path,
    content: JSON.stringify(a.page, null, 2) + "\n",
    title: pr.title,
    body: pr.body,
  });
  return {
    outcome: "published" as const,
    summary: a.summary,
    ...build,
    pr: url,
  };
}
