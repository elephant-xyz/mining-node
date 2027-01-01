// A county's Mortgage group for Atlas, built from the document archive by the
// Elephant CLI running the shared mortgage package (county-scripts
// dist/mortgage.zip). The package OCRs each PDF itself; the node only prepares
// one input per document and drives the CLI:
//
//   transform -> validate (per loan)
//   -> hash (every loan into one county CAR) -> validate (the CAR)
//   -> export-tables (tables and the Atlas page entry)
//   -> upload (CAR and tables) -> Atlas pull request
//
// Upload and the pull request are skipped in a dry run. Per-loan progress is
// kept on disk beside the outputs it indexes (state.json), so a restart
// resumes where it stopped.
//
// The CLI runner, the build-validate-hash-export chain, the Atlas page lookup
// and replace guard, the package loader and the held-loan report follow
// Aya's draft (elephant-xyz/mining-node#7).
import {
  cleanPublishedFiles,
  publicationStorage,
  type PublicationStorage,
} from "./build-space.ts";
import { removeTree } from "./remove-tree.ts";
import { execFile, type ChildProcess } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import {
  link,
  mkdir,
  readFile,
  rename,
  rm,
  stat,
  writeFile,
} from "node:fs/promises";
import { dirname, join, resolve } from "node:path";
import { promisify } from "node:util";
import AdmZip from "adm-zip";
import {
  cliError,
  isClassifiedCliFailure,
  routeCliCommand,
  runViaServe,
  sanitizeReportJson,
  shortReport,
} from "./cli-serve.ts";
import { redact } from "./redact.ts";
import { checkLocalIpfs } from "./ipfs.ts";
import { verifiedPackage } from "./runner.ts";
import type { LimitUpload } from "./upload-lanes.ts";

// ---- Clients ---------------------------------------------------------------

// A publish that cannot go on without a person: a missing token or package,
// or a mortgage group on the Atlas page this node did not publish.
export class Blocked extends Error {}
/** Waits for the next scheduled publish: a retry in a minute finds no more space. */
export class NoSpace extends Blocked {
  constructor(availableBytes: number, neededBytes?: number, detail = "") {
    const gb = (bytes: number) => (bytes / 1e9).toFixed(1) + " GB";
    const needed =
      neededBytes === undefined ? "" : `, ${gb(neededBytes)} needed`;
    super(
      `Insufficient disk space: ${gb(availableBytes)} available${needed}. ${detail}`.trim(),
    );
  }
}
export const short = (value: unknown) =>
  (JSON.stringify(value) ?? "").slice(0, 300);
// Bad PDFs, handler failures and invalid loans wait for new input.
// Other errors stop the batch so the step can retry.
class LoanFailed extends Error {}

// Return the JSON report for successful commands and failed checks.
// Throw if the CLI could not complete the command.
export type Cli = (
  args: string[],
  timeoutMs?: number,
  env?: NodeJS.ProcessEnv,
) => Promise<{ ok: boolean; report: unknown }>;
/**
 * How long a command may take. One that reads a whole CAR needs more than an
 * hour once the CAR has the documents of 100,000 mortgages.
 */
export function stepTimeoutMs([command, input]: readonly string[]) {
  const wholeCar =
    command === "hash" ||
    command === "export-tables" ||
    (command === "validate" && /\.car(\.zst)?$/.test(input));
  return (wholeCar ? 6 : 1) * 3_600_000;
}

export function elephantCli(binary: string): Cli {
  const run = promisify(execFile);
  return async (args, timeoutMs = stepTimeoutMs(args), env) => {
    // An upload to this machine's Kubo needs that node running: report it as
    // blocked rather than as a failed upload.
    if (args[0] === "upload") await checkLocalIpfs({ ...process.env, ...env });
    const route = routeCliCommand(args);
    if (route) {
      const served = await runViaServe(binary, args, timeoutMs, env, route);
      if (!served.fallback) return served.result;
    }
    let stdout: string;
    let child: ChildProcess | undefined;
    // The next node starts these again, and must not do so beside this one.
    const stop = () => child?.kill("SIGKILL");
    if (args[0] === "upload" || args[1] === "assemble")
      process.once("exit", stop);
    try {
      const running = run(binary, ["--json", ...args], {
        maxBuffer: 256 * 1024 * 1024,
        timeout: timeoutMs,
        killSignal: args[0] === "upload" ? "SIGKILL" : "SIGTERM",
        ...(env ? { env: { ...process.env, ...env } } : {}),
      });
      child = running.child;
      ({ stdout } = await running);
    } catch (e) {
      const error = e as {
        code?: number | string;
        stdout?: string;
        stderr?: string;
      };
      let report: unknown;
      if (error.stdout && typeof error.code === "number") {
        try {
          report = JSON.parse(error.stdout);
          // Handler exceptions also exit 2. Keep document failures separate
          // from setup, schema and filesystem errors, which must be retried.
          // A failed prepare workflow (including an HTTP 429, reported as
          // error_kind "rate_limited") exits 2 with its report on stdout.
          if (isClassifiedCliFailure(args, error.code, report))
            return { ok: false, report };
          error.stdout = sanitizeReportJson(report);
        } catch {}
      }
      if (
        report === undefined &&
        error.stdout &&
        (args[0] === "transform" || args[0] === "validate")
      )
        error.stdout = "";
      const detail =
        error.stderr ||
        (report !== null && report !== undefined ? shortReport(report) : e);
      const wrapped = cliError(
        `elephant-cli ${args[0]} could not run: ${String(detail).slice(0, 300)}`,
        report,
        { cause: e },
      );
      if (typeof error.code === "string") wrapped.code = error.code;
      throw wrapped;
    } finally {
      process.off("exit", stop);
    }
    try {
      return { ok: true, report: JSON.parse(stdout) };
    } catch {
      throw new Error(
        `elephant-cli ${args[0]} could not run: malformed JSON output`,
      );
    }
  };
}

/**
 * Lets the CLI refuse a build that would not leave the reserve free, and write
 * the CAR compressed, so that the disk never has to hold all of it.
 */
export function keepFree(
  cli: Cli,
  {
    reserveGB = publicationStorage().reserveGB,
    packCars = true,
    signal,
  }: PublicationStorage,
): Cli {
  return async (args, ...rest) => {
    if (args[0] !== "hash" && args[0] !== "export-tables")
      return cli(args, ...rest);
    let options = [["--keep-free", String(Math.ceil(reserveGB * 1e9))]];
    if (args[0] === "hash" && packCars) options.unshift(["--compress-car"]);
    for (;;) {
      signal?.throwIfAborted();
      try {
        const result = await cli([...args, ...options.flat()], ...rest);
        throwIfNoSpace(result.report);
        return result;
      } catch (e) {
        // A publish in progress keeps its CLI, which can be older than an option.
        const known = options.filter(
          ([name]) => !String(e).includes(`unexpected argument '${name}'`),
        );
        if (known.length === options.length) throw e;
        options = known;
      }
    }
  };
}

/**
 * Tells the CLI which years of a CAR can lack their source archives. An older
 * CLI refuses the option, and the build with it: it would call the CAR damaged.
 */
export function withoutSources(
  cli: Cli,
  field: string | undefined,
  years: readonly string[],
): Cli {
  if (!field || !years.length) return cli;
  return (args, ...rest) => {
    const reads =
      args[0] === "validate" ||
      (args[0] === "hash" && args.includes("--base-car"));
    if (!reads) return cli(args, ...rest);
    const byYear = args.includes("--by-year") ? [] : ["--by-year", field];
    const missing = ["--missing-sources", years.join(",")];
    return cli([...args, ...byYear, ...missing], ...rest);
  };
}

/** Out of space the CLI says nothing about its input. */
export function throwIfNoSpace(result: unknown) {
  const report = result as {
    error?: string;
    error_kind?: string;
    available_bytes: number;
    needed_bytes?: number;
  } | null;
  if (report?.error_kind === "insufficient_disk_space")
    throw new NoSpace(
      report.available_bytes,
      report.needed_bytes ?? undefined,
      report.error,
    );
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
// Reads a county's Atlas page and opens or updates its pull request (not
// in a dry run).
export type AtlasClient = {
  // The public copy can be minutes old; `fresh` asks GitHub itself.
  page(repo: string, path: string, fresh?: boolean): Promise<CountyPage | null>;
  propose?(o: {
    repo: string;
    branch: string;
    path: string;
    group: string; // the only group of the page this proposal changes
    replaces?: string; // another publisher's CID that the group must still have
    content: string;
    title: string;
    body: string;
  }): Promise<string>;
  // Whether a proposed pull request was merged, is still open, or was
  // closed without merging.
  status?(repo: string, url: string): Promise<"merged" | "open" | "closed">;
  // Puts an open proposal of `cid` that conflicts with the page on the current
  // page. Never opens a pull request or a branch. `verify` throws unless this
  // node may still replace the listed CID of the group.
  refresh?(o: {
    repo: string;
    url: string;
    path: string;
    group: string;
    cid: string;
    verify: (listed?: string) => Promise<void>;
  }): Promise<void>;
};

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

// GitHub REST: one branch and one ready-for-review pull request per county and
// group, updated in place by later publishes. The branch is always one commit
// on the current base that changes only its own group. All groups of a county
// share one file, so a branch left on an old base conflicts as soon as another
// group merges. A token that cannot push to Atlas keeps the branch in its
// owner's fork, synced with Atlas first, and proposes it from there: miners
// need no access to Atlas.
export function githubAtlas(
  token: string,
  send: typeof fetch = fetch,
  verificationId?: string,
  forkPollMs = 2000,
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
    if (res.status === 404 && (!init.method || init.method === "GET"))
      return null;
    if (!res.ok)
      throw Error(`GitHub ${init.method ?? "GET"} ${path}: HTTP ${res.status}`);
    return res.status === 204 ? {} : await res.json();
  }
  // The repository that holds the branch: Atlas itself, or the token owner's
  // fork of it, synced with Atlas so the branch's parent is there.
  async function branchHome(
    repo: string,
    meta: { permissions?: { push?: boolean }; name: string },
    base: string,
    parent: string,
  ): Promise<{ home: string; owner: string }> {
    if (meta.permissions?.push !== false)
      return { home: repo, owner: repo.split("/")[0] };
    const { login } = await api("/user");
    let fork = await api(`/repos/${login}/${meta.name}`);
    if (!fork?.fork || fork.parent?.full_name !== repo) {
      // Returns the existing fork when there is one under another name.
      fork = await api(`/repos/${repo}/forks`, {
        method: "POST",
        body: JSON.stringify({ default_branch_only: true }),
      });
      // GitHub creates a fork in the background.
      for (let i = 0; i < 30; i++) {
        if (await api(`/repos/${fork.full_name}/git/ref/heads/${base}`)) break;
        await new Promise((r) => setTimeout(r, forkPollMs));
      }
    }
    const home: string = fork.full_name;
    const synced = await api(`/repos/${home}/git/ref/heads/${base}`);
    if (synced?.object?.sha !== parent) {
      // A fork whose main went its own way is reset to Atlas main.
      const merged = await api(`/repos/${home}/merge-upstream`, {
        method: "POST",
        body: JSON.stringify({ branch: base }),
      }).catch(() => null);
      if (!merged)
        await api(`/repos/${home}/git/refs/heads/${base}`, {
          method: "PATCH",
          body: JSON.stringify({ sha: parent, force: true }),
        });
    }
    return { home, owner: home.split("/")[0] };
  }
  // The group of `page` on top of the `current` page of commit `parent`.
  async function commitPage(o: {
    home: string;
    parent: string;
    path: string;
    group: string;
    page: CountyPage;
    current?: CountyPage;
    message: string;
  }): Promise<string> {
    const { page, current } = o;
    if (current) {
      // The content was built minutes ago. Keep what other groups merged since.
      page.groups = Object.fromEntries(
        Object.entries({
          ...current.groups,
          [o.group]: page.groups[o.group]!,
        }).sort(([a], [b]) => (a < b ? -1 : 1)),
      );
    }
    const git = `/repos/${o.home}/git/`;
    const post = (to: string, body: unknown) =>
      api(git + to, { method: "POST", body: JSON.stringify(body) });
    const tree = await post("trees", {
      base_tree: (await api(git + "commits/" + o.parent)).tree.sha,
      tree: [
        {
          path: o.path,
          mode: "100644",
          type: "blob",
          content: JSON.stringify(page, null, 2) + "\n",
        },
      ],
    });
    const { sha } = await post("commits", {
      message: o.message,
      tree: tree.sha,
      parents: [o.parent],
    });
    return sha;
  }
  const moveBranch = (home: string, branch: string, sha: string) =>
    api(`/repos/${home}/git/refs/heads/${branch}`, {
      method: "PATCH",
      body: JSON.stringify({ sha, force: true }),
    });
  async function pull(repo: string, url: string) {
    const number = new RegExp(
      `^https://github\\.com/${repo.replace(/[.]/g, "\\.")}/pull/(\\d+)$`,
    ).exec(url)?.[1];
    if (!number) throw Error("Not a pull request of " + repo + ": " + url);
    const pr = await api(`/repos/${repo}/pulls/${number}`);
    if (!pr) throw Error("Pull request not found: " + url);
    return pr;
  }
  async function pageAt(
    repo: string,
    path: string,
    ref: string,
  ): Promise<CountyPage | undefined> {
    const file = await api(`/repos/${repo}/contents/${path}?ref=${ref}`);
    return file && JSON.parse(Buffer.from(file.content, "base64").toString());
  }
  return {
    page: async (repo, path, fresh) =>
      fresh
        ? ((await pageAt(repo, path, "main")) ?? null)
        : publicPage(repo, path, send),
    async refresh({ repo, url, path, group, cid, verify }) {
      const pr = await pull(repo, url);
      const home: string | undefined = pr.head.repo?.full_name;
      // GitHub needs a moment to find out; null means not yet.
      if (!home || pr.state !== "open" || pr.mergeable !== false || pr.draft)
        return;
      const main = await api(`/repos/${repo}/git/ref/heads/${pr.base.ref}`);
      const parent: string = main.object.sha;
      const { parents } = await api(
        `/repos/${home}/git/commits/${pr.head.sha}`,
      );
      const [page, before, current] = await Promise.all([
        pageAt(home, path, pr.head.sha),
        pageAt(home, path, parents[0].sha),
        pageAt(repo, path, parent),
      ]);
      const listed = current?.groups?.[group]?.cid;
      // A removed page, or another version of the group on it, is for the next
      // publish to decide on.
      if (
        !current ||
        page?.groups?.[group]?.cid !== cid ||
        listed !== before?.groups?.[group]?.cid
      )
        return;
      await verify(listed);
      const sha = await commitPage({
        home,
        parent,
        path,
        group,
        page: { ...current, groups: page.groups },
        current,
        message: pr.title,
      });
      const branch: string = pr.head.ref;
      const ref = await api(`/repos/${home}/git/ref/heads/${branch}`);
      if (ref?.object.sha === pr.head.sha) await moveBranch(home, branch, sha);
    },
    async status(repo, url) {
      const pr = await pull(repo, url);
      return pr.merged ? "merged" : pr.state === "open" ? "open" : "closed";
    },
    async propose({
      repo,
      branch,
      path,
      group,
      replaces,
      content,
      title,
      body,
    }) {
      const draft = verificationId !== undefined;
      if (draft) {
        branch = `mining-node-e2e/${verificationId}/${branch}`;
        title = "[E2E · DO NOT MERGE] " + title;
        body = "Verification only. Leave this draft unmerged.\n\n" + body;
      }
      const meta = await api(`/repos/${repo}`);
      if (!meta) throw Error("Atlas repository not found: " + repo);
      const base: string = meta.default_branch;
      const head = await api(`/repos/${repo}/git/ref/heads/${base}`);
      const parent: string = head.object.sha;
      const current = await pageAt(repo, path, parent);
      const listed = current?.groups?.[group]?.cid;
      if (replaces && listed !== replaces)
        throw new Blocked(
          `Atlas changed: its ${group} group is now ${listed}, not ${replaces}`,
        );
      const { home, owner } = await branchHome(repo, meta, base, parent);
      const [open] =
        (await api(
          `/repos/${repo}/pulls?state=open&head=${owner}:${encodeURIComponent(branch)}`,
        )) ?? [];
      const ref = await api(`/repos/${home}/git/ref/heads/${branch}`);
      if (draft && (ref || open))
        throw new Blocked(
          "Atlas verification branch already exists. Use a fresh verification ID.",
        );
      const page = JSON.parse(content) as CountyPage;
      const sha = await commitPage({
        home,
        parent,
        path,
        group,
        page,
        current,
        message: title,
      });
      if (ref) await moveBranch(home, branch, sha);
      else
        await api(`/repos/${home}/git/refs`, {
          method: "POST",
          body: JSON.stringify({ ref: "refs/heads/" + branch, sha }),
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
        body: JSON.stringify({
          title,
          body,
          head: home === repo ? branch : `${owner}:${branch}`,
          base,
          draft,
        }),
      });
      if (draft && pr.draft !== true)
        throw new Blocked("Atlas did not confirm a draft PR");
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
  transformZip: string;
  sha256: string;
};

// Import seed() and give transform the same verified ZIP, even if the
// configured package is replaced during a run.
export async function loadMortgagePackage(
  source: { packagePath: string; sha256: string },
  work: string,
): Promise<LoadedPackage> {
  const { code, bytes } = await verifiedPackage(source);
  const pkg = (await import(
    "data:text/javascript;base64," + code.toString("base64")
  )) as MortgagePackage;
  if (typeof pkg.seed !== "function" || typeof pkg.version !== "string")
    throw Error("The mortgage package does not export seed() and version");
  await mkdir(work, { recursive: true });
  const transformZip = join(work, `mortgage-${source.sha256}.zip`);
  const tmp = transformZip + "." + randomUUID();
  await writeFile(tmp, bytes);
  await rename(tmp, transformZip);
  return { pkg, transformZip, sha256: source.sha256 };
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
    const raw = await store.get(name);
    let m: Manifest;
    try {
      m = JSON.parse(raw!.toString());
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
  seeded?: boolean;
  error?: string;
};
export type Progress = {
  plan?: { keys: string[]; inputs: Record<string, string>; cliSha256?: string };
  loans: Record<string, LoanState>;
};
export type Last = {
  at: number;
  cid: string;
  loans: number;
  keys?: string[];
  cids?: string[]; // every groups.mortgage CID this node has proposed
  pr?: string;
};

export async function readJson<T>(path: string, fallback: T): Promise<T> {
  try {
    return JSON.parse(await readFile(path, "utf8")) as T;
  } catch (e) {
    if ((e as NodeJS.ErrnoException).code === "ENOENT") return fallback;
    throw e;
  }
}
export async function writeJson(path: string, value: unknown) {
  const tmp = path + ".tmp";
  await writeFile(tmp, JSON.stringify(value, null, 1) + "\n");
  await rename(tmp, path);
}
export const readLast = (work: string) =>
  readJson<Last | undefined>(join(work, "last.json"), undefined);
const exists = (path: string) =>
  stat(path).then(
    () => true,
    () => false,
  );
const sha = (data: string | Buffer) =>
  createHash("sha256").update(data).digest("hex");

// One run at a time per county (the node and the command line share the
// work directory). A lock left by a process that died is taken over.
const held = new Set<string>();
/** Someone else works in the directory. That says nothing about the publish. */
export class LockBusy extends Error {}
export async function lock(work: string) {
  await mkdir(work, { recursive: true });
  const path = resolve(work, ".lock");
  if (held.has(path))
    throw new LockBusy("Another publish is running in " + work);
  held.add(path);
  try {
    await acquire(path);
  } catch (e) {
    held.delete(path);
    throw e;
  }
  return async () => {
    try {
      await rm(path, { force: true });
    } finally {
      held.delete(path);
    }
  };
}
export function lockOwnerAlive(
  path: string,
  pid: number,
  acquiring = false,
): boolean {
  if (!Number.isSafeInteger(pid) || pid <= 0) return false;
  if (pid === process.pid) return !acquiring && held.has(resolve(path));
  try {
    process.kill(pid, 0);
    return true;
  } catch (e) {
    return (e as NodeJS.ErrnoException).code === "EPERM";
  }
}

async function acquire(path: string) {
  for (let i = 0; i < 2; i++) {
    try {
      // A second process must never observe an empty lock as a dead PID.
      const tmp = path + "." + randomUUID();
      await writeFile(tmp, String(process.pid), { flag: "wx" });
      try {
        await link(tmp, path);
      } finally {
        await rm(tmp, { force: true });
      }
      return;
    } catch (e) {
      if ((e as NodeJS.ErrnoException).code !== "EEXIST") throw e;
      const pid = Number(await readFile(path, "utf8").catch(() => "0"));
      if (lockOwnerAlive(path, pid, true))
        throw new LockBusy("Another publish is running (pid " + pid + ")");
      await rm(path, { force: true });
    }
  }
  throw new LockBusy("Cannot lock " + path);
}

// The key of a data group on an Atlas county page: Mortgage -> mortgage.
export const groupKey = (dataGroup: string) =>
  dataGroup.toLowerCase().replaceAll(" ", "_");

// ---- The stage ---------------------------------------------------------------

export type Options = PublicationStorage & {
  state: string;
  county: string;
  dataGroup: string; // from the county input, e.g. Mortgage
  fips: string;
  work: string; // data/publish/<county>
  store: Store;
  mortgage: LoadedPackage;
  cli: Cli;
  cliSha256?: string;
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
        command: "transform",
        cli: o.cliSha256,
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
  progress.plan = { keys, inputs, cliSha256: o.cliSha256 };
  await writeJson(join(o.work, "state.json"), progress);
  await writeJson(join(o.work, "docs.json"), docs);
  await writeJson(join(o.work, "held.json"), held);
  return { docSetHash, documents: docs.length, seeded, held: held.length };
}

function addJson(zip: AdmZip, name: string, value: object) {
  zip.addFile(name, Buffer.from(JSON.stringify(value)));
}

async function prepareInput(o: Options, doc: Doc, path: string) {
  const bytes = await o.store.get(doc.pdf.key);
  if (!bytes || sha(bytes) !== doc.pdf.sha256)
    throw new LoanFailed("archived PDF missing or not matching its receipt");
  const zip = new AdmZip();
  zip.addFile("captures/document.pdf", bytes);
  addJson(zip, "captures/receipt.json", {
    fips: o.fips,
    loans: [{ ...doc.loan, document: "document" }],
  });
  // The document first: it is what the source URL returns.
  addJson(zip, "captures.json", {
    ...(doc.loan.sourceUrl ? { sourceUrl: doc.loan.sourceUrl } : {}),
    captures: [
      { name: "document", path: "captures/document.pdf" },
      { name: "receipt", path: "captures/receipt.json" },
    ],
  });
  const seed = seedFor(doc, o.mortgage.pkg, o.parcelRule);
  if ("parcel" in seed) {
    addJson(zip, "parcel.json", { parcel_identifier: seed.parcel });
    addJson(zip, "address.json", { unnormalized_address: seed.address });
  }
  await writeFile(path, zip.toBuffer());
  return "parcel" in seed;
}

// Handler mode writes the Mortgage root and the handler writes both seed
// entities. Without their Seed root, hash would key this loan as Seedless.
async function addSeed(path: string) {
  const zip = new AdmZip(path);
  addJson(zip, "data/address_has_parcel.json", {
    from: { "/": "./address.json" },
    to: { "/": "./parcel.json" },
  });
  addJson(zip, "data/seed.json", {
    label: "Seed",
    relationships: { address_has_parcel: { "/": "./address_has_parcel.json" } },
  });
  await writeFile(path, zip.toBuffer());
}

// Transform and validate up to `limit` outstanding loans, saving progress
// after each. Only a validated ZIP may enter the county hash.
export async function buildLoans(o: Options, limit = Infinity) {
  const path = join(o.work, "state.json");
  const progress = await readJson<Progress>(path, { loans: {} });
  if (!progress.plan) throw Error("No plan: run plan() first");
  if (progress.plan.cliSha256 !== o.cliSha256)
    throw Error("Another run changed the elephant-cli version of this plan");
  const { keys, inputs } = progress.plan;
  const todo: string[] = [];
  for (const key of keys) {
    const s = progress.loans[key];
    const built =
      s?.input === inputs[key] &&
      (s.error ||
        (await exists(join(o.work, "loans", key, "transformed.zip"))));
    if (!built) todo.push(key);
  }
  const batch = todo.slice(0, limit);
  const docs = new Map(
    (await readJson<Doc[]>(join(o.work, "docs.json"), [])).map((d) => [
      d.key,
      d,
    ]),
  );
  let next = 0;
  let saving = Promise.resolve();
  let fatal: unknown;
  const worker = async () => {
    while (next < batch.length && !fatal) {
      const key = batch[next++];
      const doc = docs.get(key)!;
      const state: LoanState = { input: inputs[key] };
      try {
        const out = join(o.work, "loans", key);
        await rm(out, { recursive: true, force: true });
        await mkdir(out, { recursive: true });
        const input = join(out, "input.zip");
        const zip = join(out, "pending.zip");
        state.seeded = await prepareInput(o, doc, input);
        const transformed = await o
          .cli(
            [
              "transform",
              "--input-zip",
              input,
              "--transform-zip",
              o.mortgage.transformZip,
              "--data-group",
              o.dataGroup,
              "--embed-captures",
              "--output-zip",
              zip,
            ],
            o.timeoutMs ?? 300000,
          )
          .finally(() => rm(input));
        if (!transformed.ok)
          throw new LoanFailed(
            "transform failed: " +
              JSON.stringify(transformed.report).slice(0, 300),
          );
        if (state.seeded) await addSeed(zip);
        const checked = await o.cli([
          "validate",
          zip,
          "--output-csv",
          join(out, "validate.csv"),
        ]);
        if (!checked.ok)
          throw new LoanFailed(
            "validation failed: " +
              JSON.stringify(checked.report).slice(0, 300),
          );
        await rename(zip, join(out, "transformed.zip"));
        o.log?.(`${key}: ${state.seeded ? "seeded" : "seedless"}`);
      } catch (e) {
        if (!(e instanceof LoanFailed)) {
          fatal ??= e;
          return;
        }
        state.error = e.message.slice(0, 300);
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
  if (fatal) throw fatal;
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

// The mortgage handler writes one loan_<n>.json per loan, including loans
// with no address relationship. Skip captures and other entity records.
function loanFields(zip: string) {
  return new AdmZip(zip)
    .getEntries()
    .filter((entry) => /^data\/loan_\d+\.json$/.test(entry.entryName))
    .map(
      (entry) =>
        JSON.parse(entry.getData().toString()) as Record<string, unknown>,
    );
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
  if (progress.plan.cliSha256 !== o.cliSha256)
    throw Error("Another run changed the elephant-cli version of this plan");
  const out = join(o.work, "out");
  const county = join(o.work, "county");
  await rm(out, { recursive: true, force: true });
  await removeTree(county);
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
    const zip = join(o.work, "loans", key, "transformed.zip");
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
    // hash reads a directory of ZIPs. Include only validated loans in this plan.
    await link(zip, join(county, key + ".zip"));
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

  const cli = keepFree(o.cli, o);
  const car = join(out, `${o.county}-${groupKey(o.dataGroup)}.car`);
  const run = async (step: string, args: string[]) => {
    const r = await cli(args);
    if (!r.ok)
      throw Error(`${step} failed: ` + JSON.stringify(r.report).slice(0, 300));
    return r.report;
  };
  await run("hash", [
    "hash",
    county,
    "--no-output-zip",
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
  const group = updated.groups?.[groupKey(o.dataGroup)];
  if (!group?.cid)
    throw Error(`export-tables wrote no ${groupKey(o.dataGroup)} group`);
  await writeJson(join(out, "summary.json"), summary);
  return {
    summary,
    keys,
    car,
    tables: join(out, "tables"),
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
  o: {
    state: string;
    county: string;
    fips: string;
    dataGroup: string;
    dryRun: boolean;
  },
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
  const key = groupKey(o.dataGroup);
  const title = `${o.state}/${o.county}: ${key} group, ${s.loans} loans`;
  const body = [
    `${o.dataGroup} group for ${o.county}, ${o.state} (FIPS ${o.fips}), published by the mining node.`,
    "",
    "| | |",
    "| --- | --- |",
    `| groups.${key} cid | \`${a.group.cid}\` |`,
    `| tables | \`${a.group.tables}\` |`,
    `| schema | \`${a.group.schema}\` |`,
    `| loans | ${s.loans} (${s.seeded} with a parcel, ${s.seedless} Seedless) |`,
    `| delta vs last publish | ${sign(d.loans)} loans (${sign(d.added)} added, ${d.removed === null ? "n/a" : "-" + d.removed} removed) |`,
    `| previous cid | ${last ? "`" + last.cid + "`" : "none"} |`,
    ...(replaces
      ? [
          `| replaces | \`${replaces}\`, a ${key} group this node did not publish |`,
        ]
      : []),
    `| archived documents | ${s.documents} (+${s.held} held without a PDF) |`,
    `| not published | ${s.failed} |`,
    `| ${key} package | ${pkg.version} (\`${pkg.sha256.slice(0, 12)}\`) |`,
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
    "Every loan passed `elephant-cli transform` and `elephant-cli validate`. The county CAR also passed validation.",
    ...(o.dryRun
      ? ["", "**Dry run**: nothing was uploaded; do not merge."]
      : []),
  ].join("\n");
  return { title, body };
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
};
export async function finish(
  o: Options & {
    repo: string;
    dryRun: boolean;
    allowReplace?: boolean;
    last?: Last;
    atlas: AtlasClient;
    beforeUpload?: () => Promise<void>;
  },
): Promise<Finished> {
  const path = `counties/${o.state}/${o.county}.json`;
  const page = await o.atlas.page(o.repo, path);
  const published = page?.groups?.[groupKey(o.dataGroup)]?.cid;
  // Ours if this node proposed it, even when a later proposal is still open.
  const foreign =
    published && published !== o.last?.cid && !o.last?.cids?.includes(published)
      ? published
      : null;
  // A dry run only reports it: nothing is replaced without a publish.
  if (foreign && !o.allowReplace && !o.dryRun)
    throw new Blocked(
      `${o.state}/${o.county} already publishes a ${groupKey(o.dataGroup)} group (${published}) this node did not publish; set publish.allowReplace after deciding how its loans carry over`,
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
    return { outcome: "dry-run" as const, summary: a.summary, ...build };
  if (!o.atlas.propose) throw Error("Publishing needs a GitHub Atlas client");
  await uploadGroupArtifacts({
    context: o.county + "." + groupKey(o.dataGroup),
    cli: o.cli,
    car: a.car,
    tablesDir: a.tables!,
    outDir: out,
    beforeUpload: o.beforeUpload,
    limitUpload: o.limitUpload,
    signal: o.signal,
  });
  await o.beforeUpload?.();
  const url = await o.atlas.propose({
    repo: o.repo,
    branch: `mining-node/${groupKey(o.dataGroup)}-${o.state.toLowerCase()}-${o.county}`,
    path,
    group: groupKey(o.dataGroup),
    content: JSON.stringify(a.page, null, 2) + "\n",
    title: pr.title,
    body: pr.body,
  });
  if (o.cleanBuildFiles !== false) await cleanPublishedFiles(out);
  return {
    outcome: "published" as const,
    summary: a.summary,
    ...build,
    pr: url,
  };
}

// execFile retains both streams on the cause, even when the summary was clipped.
export function cliFailureReport(e: unknown) {
  const cause = (e as Error)?.cause as
    | { stdout?: string; stderr?: string; code?: unknown }
    | undefined;
  if (!cause?.stdout && !cause?.stderr) return { error: String(e) };
  let stdout: unknown = cause.stdout;
  if (cause.stdout) {
    try {
      stdout = JSON.parse(cause.stdout);
    } catch {}
  }
  return {
    error: (e as Error).message,
    stdout,
    stderr: cause.stderr,
    code: cause.code,
  };
}

// Keep the full diagnostic on one line so heartbeat log tails can omit it.
export function localCliFailure(label: string, report: unknown, limit = 4096) {
  const detail =
    JSON.stringify(report, (key, value) => {
      if (
        /authorization|cookie|token|password|passwd|secret|credential|(?:api|access|private)[_-]?key/i.test(
          key,
        )
      )
        return "[redacted]";
      if (
        limit === 4096 &&
        value &&
        typeof value === "object" &&
        ("error_kind" in value || "error" in value || "cause" in value)
      ) {
        const { error_kind, error, cause } = value;
        return { error_kind, error, cause, ...value };
      }
      return typeof value === "string"
        ? redact(
            value.replace(/(https?:\/\/[^\s?]+)\?[^\s]*/gi, "$1?[redacted]"),
          )
        : value;
    }) ?? "";
  const line = Buffer.from(`[local-cli] ${label} failed: ${detail}`);
  console.warn(
    line.length > limit
      ? line.toString("utf8", 0, limit - 24) + "...[truncated]"
      : line.toString(),
  );
  return detail.slice(0, 300);
}

/** The packages of a CAR to upload, by year, and which of them are up already. */
export type PackageUpload = {
  field: string;
  roots: Record<string, string>;
  has(root: string): boolean;
  sent(root: string): Promise<void>;
  /** Years without all of their source archives in the CAR. */
  missing?: readonly string[];
  /** What fetching those archives has to leave free. */
  reserveGB?: number;
};

// A gateway answers a few requests per second, and each record is one.
export const READ_YEAR_HOURS = 12;

// A single durable step can upload both files in sequence, plus queue and build
// time. If many packages take longer, the next attempt goes on after the last.
export const publishTimeouts = {
  inactivityTimeout: { hours: 14 },
  abortTimeout: { hours: 2 },
};

export async function uploadGroupArtifacts({
  limitUpload,
  signal,
  ...o
}: {
  context: string;
  cli: Cli;
  car: string;
  tablesDir: string;
  outDir: string;
  beforeUpload?: () => Promise<void>;
  /** Uploads these packages of the CAR instead of all of it. */
  packages?: PackageUpload;
  limitUpload?: LimitUpload;
  signal?: AbortSignal;
}): Promise<void> {
  if (limitUpload)
    return limitUpload(o.car, () => uploadGroupArtifacts(o), signal);
  // The target comes from the node's environment: the node's own Kubo at
  // IPFS_API (default http://127.0.0.1:5001), or a hosted service with
  // IPFS_API and IPFS_API_TOKEN or FILEBASE_*.
  const { packages } = o;
  const uploads: {
    kind: string;
    file: string;
    options?: string[];
    root?: string;
    hours?: number;
  }[] = packages
    ? Object.entries(packages.roots).map(([name, root]) => {
        const options = ["--by-year", packages.field, "--package", name];
        const upload = { kind: "package-" + name, file: o.car, options, root };
        if (!packages.missing?.includes(name)) return upload;
        // They come from the last package of that year. After a failure the next
        // attempt goes on with the file, so it is not in the folder of a build.
        options.push(
          "--fetch-sources",
          join(dirname(o.outDir), `sources-${name}.car`),
          "--keep-free",
          String(Math.ceil((packages.reserveGB ?? 0) * 1e9)),
        );
        return { ...upload, hours: READ_YEAR_HOURS };
      })
    : [{ kind: "car", file: o.car }];
  uploads.push({ kind: "tables", file: o.tablesDir });
  for (const { kind, file, options = [], root, hours = 6 } of uploads) {
    // A year without changes, or one that went up before a failure.
    if (root && packages?.has(root)) continue;
    await o.beforeUpload?.();
    const label = `${o.context}: upload ${kind}`;
    const res = await o
      .cli(
        [
          "upload",
          file,
          ...options,
          "--output-json",
          join(o.outDir, `upload-${kind}.json`),
        ],
        hours * 60 * 60 * 1000,
      )
      .catch((e) => {
        const message = localCliFailure(label, cliFailureReport(e), 16384);
        throw e instanceof Blocked ? new Blocked(message) : Error(message);
      });
    if (!res.ok)
      throw Error(
        `upload of the ${kind} failed: ` +
          localCliFailure(label, res.report, 16384),
      );
    if (root) {
      const sent = (res.report as { root?: string } | null)?.root;
      if (sent !== root)
        throw Error(`upload of the ${kind} sent ${sent}, not ${root}`);
      await packages!.sent(root);
    }
  }
}
