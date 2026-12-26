// A run numbers records by line in rows.jsonl. progress.json tracks the
// next new row and failed rows to retry, even after earlier prepared ZIPs
// merge and leave disk. Only completed fetches are visible in prepared/.
// run.json marks the run safe for cleanup.
import { createHash } from "node:crypto";
import {
  appendFile,
  link,
  mkdir,
  readFile,
  rename,
  rm,
  stat,
  writeFile,
} from "node:fs/promises";
import { dirname, join } from "node:path";
import { createConnection } from "node:net";
import { setTimeout as sleep } from "node:timers/promises";
import { CliTransportError } from "./cli-serve.ts";
import {
  cliFailureReport,
  localCliFailure,
  readJson,
  writeJson,
  short,
  type Cli,
} from "./mortgage-publish.ts";

export type PrepareOptions = {
  county: string;
  script: string[]; // the flags that name the workflow: a verified ZIP, or a built-in source
  params: Record<string, unknown>;
  from: string; // YYYY-MM-DD, inclusive
  to: string; // YYYY-MM-DD, inclusive
  list?: object[]; // the records to fetch, instead of listing the dates
  runDir: string;
  cli: Cli;
  cdpUrl?: string;
  minGapMs: number;
  timeoutMs: number;
  limit?: number; // fetch at most this many records in this batch
  receipt: string;
  log?: (line: string) => void;
  wait?: (ms: number) => Promise<unknown>;
};

export type ListReport = {
  count: number;
  portal_total: number | null;
  listed_count: number | null;
  truncated: boolean;
  gaps: string[];
};

export type PrepareRun = {
  list: ListReport;
  // The site's own total matches what was listed, nothing was cut off and
  // the workflow reported no gaps.
  complete: boolean;
  more: boolean; // another batch is needed
  retryOnly: boolean; // wait for cooldown before that batch
  fetched: number; // this batch, or the total in the final summary
  failed: { record: number; error: string }[];
  stopped?: SiteStop;
};

/** The site or the route to it pushed back: pause the source, not one record. */
export type SiteStop = {
  reason: "rate_limited" | "proxy_error";
  retryAfterSeconds?: number;
  error?: string;
  /** The gate was closed: the site was not asked, so this was no turn. */
  unasked?: boolean;
};

const DATE = /^\d{4}-\d{2}-\d{2}$/;

// The browser endpoint of a dedicated Chrome profile, as Chrome itself writes
// it. Only loopback: the node never accepts a remote browser.
export async function localCdpUrl(profileDir: string) {
  const [port, path] = (
    await readFile(join(profileDir, "DevToolsActivePort"), "utf8")
  )
    .trim()
    .split(/\r?\n/);
  if (
    !/^\d{1,5}$/.test(port ?? "") ||
    !/^\/devtools\/browser\/[\da-f-]+$/i.test(path ?? "")
  )
    throw Error("Invalid local Chrome endpoint in " + profileDir);
  return "ws://127.0.0.1:" + port + path;
}

export const recordStem = (n: number) => String(n).padStart(4, "0");

function rateLimit(report: unknown): SiteStop | undefined {
  const failure = report as {
    error_kind?: string;
    retry_after_seconds?: number;
    unasked?: boolean;
  };
  if (failure?.error_kind === "rate_limited")
    return {
      reason: "rate_limited",
      retryAfterSeconds: failure.retry_after_seconds,
      ...(failure.unasked && { unasked: true }),
    };
}

const PROXY_KIND_RE = /proxy|socks/i;
const PROXY_ERROR_RE =
  /--source-proxy|\bsocks5?h?\b|\bproxy (?:connect|unavailable|failed|refused|timeout|unreachable)/i;

function isProxyReport(report: unknown): boolean {
  const f = report as { error_kind?: unknown; error?: unknown } | null;
  const err = String(f?.error ?? "").replace(/Command failed: [^\n]*/, "");
  return (
    PROXY_KIND_RE.test(String(f?.error_kind ?? "")) || PROXY_ERROR_RE.test(err)
  );
}

function loopbackPortReachable(sourceProxy: string): Promise<boolean> {
  const port = Number(sourceProxy.slice("socks5://127.0.0.1:".length));
  return new Promise((resolve) => {
    const socket = createConnection({
      host: "127.0.0.1",
      port,
      timeout: 1000,
    });
    const done = (ok: boolean) => {
      socket.destroy();
      resolve(ok);
    };
    socket.once("connect", () => done(true));
    socket.once("timeout", () => done(false));
    socket.once("error", () => done(false));
  });
}

export async function stopReason(
  report: unknown,
  sourceProxy?: string,
): Promise<SiteStop | undefined> {
  const limited = rateLimit(report);
  if (limited || !sourceProxy) return limited;
  const why = isProxyReport(report)
    ? "failed"
    : !(await loopbackPortReachable(sourceProxy))
      ? `unreachable (${sourceProxy})`
      : undefined;
  if (why)
    return {
      reason: "proxy_error",
      error: `Source proxy ${why}: ${short(report)}`.slice(0, 300),
    };
}

/** `prepare list` and `prepare fetch` for one source. A crash is a failed report. */
export async function prepareCommand(o: {
  cli: Cli;
  script: string[];
  params?: Record<string, unknown>;
  paramsPath: string;
  timeoutMs: number;
  env?: NodeJS.ProcessEnv;
  cdpUrl?: string;
  sourceProxy?: string;
}): Promise<
  (operation: "list" | "fetch", ...args: string[]) => ReturnType<Cli>
> {
  if (o.params !== undefined)
    await writeFile(o.paramsPath, JSON.stringify(o.params));
  const common = [
    ...o.script,
    "--params",
    o.paramsPath,
    "--timeout-ms",
    String(o.timeoutMs),
    ...(o.cdpUrl ? ["--cdp-url", o.cdpUrl] : []),
    ...(o.sourceProxy ? ["--source-proxy", o.sourceProxy] : []),
  ];
  return (operation, ...args) =>
    o
      .cli(
        ["prepare", operation, ...common, ...args],
        o.timeoutMs + 60000,
        o.env,
      )
      .catch((e) => {
        if (e instanceof CliTransportError) throw e;
        return {
          ok: false,
          report:
            operation === "list" ? cliFailureReport(e) : { error: String(e) },
        };
      });
}

export function listReport(raw: unknown): ListReport {
  const report = raw as Partial<ListReport>;
  return {
    count: report.count ?? 0,
    portal_total: report.portal_total ?? null,
    listed_count: report.listed_count ?? null,
    truncated: report.truncated ?? false,
    gaps: report.gaps ?? [],
  };
}

export const listComplete = (list: ListReport, rows: number) =>
  !list.truncated &&
  !list.gaps.length &&
  list.count === rows &&
  (list.listed_count === null || list.listed_count === rows) &&
  (list.portal_total === null || list.portal_total === rows);

export const readRows = async (path: string) =>
  (await readFile(path, "utf8")).split("\n").filter((line) => line.trim());

type Progress = {
  list: ListReport;
  next: number;
  ready?: number;
  skipped?: number;
  failed: PrepareRun["failed"];
};

export function validateRange(o: { from: string; to: string }) {
  if (!DATE.test(o.from) || !DATE.test(o.to) || o.from > o.to)
    throw Error(`Invalid date range ${o.from}..${o.to}`);
}

const readText = async (path: string) =>
  (await readFile(path, "utf8")).replace(/^\uFEFF/, "");
const contentId = (text: string) =>
  "list-" + createHash("sha256").update(text).digest("hex").slice(0, 12);

/** Names a list by its content, without the cost of parsing every row. */
export const listId = async (path: string) => contentId(await readText(path));

// The list: one record per CSV row, named by the header. Every value stays
// text, so a parcel number keeps its leading zeros.
export async function readList(path: string) {
  const text = await readText(path);
  const table: string[][] = [[]];
  const field = /("(?:[^"]|"")*"|(?:[^",\r\n][^,\r\n]*)?)(,|\r?\n|$)/y;
  while (field.lastIndex < text.length) {
    const m = field.exec(text);
    if (!m) throw Error("Invalid CSV in " + path);
    table
      .at(-1)!
      .push(
        m[1].startsWith('"') ? m[1].slice(1, -1).replaceAll('""', '"') : m[1],
      );
    if (m[2] !== ",") table.push([]);
  }
  const [header, ...rows] = table.filter((r) => r.some((v) => v.trim()));
  if (!header || !rows.length) throw Error("No records in " + path);
  if (rows.some((r) => r.length !== header.length))
    throw Error("A row does not match the header in " + path);
  return {
    id: contentId(text),
    rows: rows.map((r) =>
      Object.fromEntries(header.map((name, i) => [name.trim(), r[i]])),
    ),
  };
}

const validLists = new Map<string, string>();

/** Fails like `readList`, but parses a file only once until it changes. */
export async function checkList(path: string) {
  // Nobody can set the change time back, unlike the modification time.
  const { ino, size, ctimeNs } = await stat(path, { bigint: true });
  const version = [ino, size, ctimeNs].join();
  if (validLists.get(path) === version) return;
  await readList(path);
  validLists.set(path, version);
}

export async function fetchedRows(path: string) {
  const text = await readFile(path, "utf8").catch((e) => {
    if (e.code !== "ENOENT") throw e;
    return "";
  });
  return new Set(text.split("\n").filter(Boolean));
}

export const uniqueRows = (list: object[]) =>
  new Set(list.map((row) => JSON.stringify(row)));

export async function listRows(list: object[], completedDir: string) {
  const rows = uniqueRows(list);
  const fetched = await fetchedRows(join(completedDir, "list-fetched.jsonl"));
  return { rows, fetched };
}

export async function prepareRun(o: PrepareOptions): Promise<PrepareRun> {
  if (!o.list) validateRange(o);
  const summaryPath = join(o.runDir, "run.json");
  // The publisher may remove a finished run before the scheduler journals
  // its cursor. Keep a durable receipt outside that run, and link it last.
  async function finish() {
    await link(o.receipt, summaryPath).catch((e) => {
      if (e.code !== "ENOENT" && e.code !== "EEXIST") throw e;
    });
  }
  const done = await readJson<PrepareRun | null>(o.receipt, null);
  if (done) {
    await finish();
    return { ...done, fetched: 0 };
  }
  const log = o.log ?? (() => {});
  const wait = o.wait ?? sleep;
  await mkdir(join(o.runDir, "records"), { recursive: true });
  await mkdir(join(o.runDir, "prepared"), { recursive: true });
  const prepare = await prepareCommand({
    ...o,
    paramsPath: join(o.runDir, "params.json"),
  });

  const rowsPath = join(o.runDir, "rows.jsonl");
  const checkpoint = join(o.runDir, "progress.json");
  const saved = await readJson<Progress | null>(checkpoint, null);
  const run: PrepareRun = {
    list: saved?.list ?? {
      count: 0,
      portal_total: null,
      listed_count: null,
      truncated: false,
      gaps: [],
    },
    complete: false,
    fetched: 0,
    more: true,
    retryOnly: true,
    failed: saved?.failed ?? [],
  };
  // An edited list must not publish a record twice, so fetch only new rows.
  const fetchedPath = join(dirname(o.receipt), "list-fetched.jsonl");
  const fetched = o.list && (await fetchedRows(fetchedPath));
  let lines: string[] | undefined;
  if (!saved && o.list && fetched) {
    lines = [...uniqueRows(o.list)].filter((row) => !fetched.has(row));
    await writeFile(rowsPath, lines.map((row) => row + "\n").join(""));
    run.list.count = lines.length;
  } else if (!saved) {
    const listed = await prepare(
      "list",
      "--from",
      o.from,
      "--to",
      o.to,
      "--output-jsonl",
      rowsPath,
    );
    if (!listed.ok) {
      run.stopped = await stopReason(listed.report);
      localCliFailure(`${o.county}: list ${o.from}..${o.to}`, listed.report);
      return run;
    }
    run.list = listReport(listed.report);
  }
  lines ??= await readRows(rowsPath);

  const { list } = run;
  run.complete = listComplete(list, lines.length);
  if (!run.complete) {
    log(
      `${o.county}: incomplete list ${o.from}..${o.to} (${lines.length} rows): ${short(list)}`,
    );
    return run;
  }
  let next = saved?.next ?? 0;
  let skipped = saved?.skipped ?? 0;
  const save = (ready?: number) =>
    writeJson(checkpoint, { list, next, failed: run.failed, ready, skipped });
  if (!saved) await save();
  const staged = (n: number) =>
    join(o.runDir, "records", recordStem(n) + ".zip");
  const deliver = async (n: number) => {
    const archivePath = join(o.runDir, "prepared", recordStem(n) + ".zip");
    await rename(staged(n), archivePath).catch((e) => {
      if (e.code !== "ENOENT" || n !== saved?.ready) throw e;
    });
    const row = lines[n - 1];
    if (fetched && !fetched.has(row)) {
      await appendFile(fetchedPath, row + "\n");
      fetched.add(row);
    }
  };
  // Persist progress before the atomic handoff. A missing staged ZIP on
  // restart means it was delivered and may even have been cleaned up.
  if (saved?.ready) {
    await deliver(saved.ready);
    await save();
  }
  // New rows alone, as the site can hold the run at each failure. Otherwise at
  // most one attempt per outstanding failure.
  const total = lines.length - next || run.failed.length;
  let attempts = 0;
  for (let i = 0; i < total; i++) {
    const fresh = next < lines.length;
    const n = fresh ? next + 1 : run.failed[0].record;
    // Another list may have delivered this row while this run was paused.
    if (fetched?.has(lines[n - 1])) {
      if (fresh) next++;
      else run.failed.shift();
      skipped++;
      continue;
    }
    if (attempts++ >= (o.limit ?? Infinity)) break;
    if (next && o.minGapMs) await wait(o.minGapMs);
    const record = join(o.runDir, "records", recordStem(n) + ".json");
    await writeFile(record, lines[n - 1]);
    await rm(staged(n), { force: true });
    const result = await prepare(
      "fetch",
      "--input",
      record,
      "--output-zip",
      staged(n),
    );
    if (!result.ok) run.stopped = await stopReason(result.report);
    if (run.stopped) {
      if (attempts > 1) delete run.stopped.unasked;
      log(
        `${o.county}: ${run.stopped.error ?? "rate limited"} at record ${n}; stopping this run`,
      );
      break;
    }
    if (fresh) next++;
    else run.failed.shift();
    if (result.ok) {
      await stat(staged(n));
      await save(n);
      await deliver(n);
      run.fetched++;
    } else {
      const error = short(result.report);
      run.failed.push({ record: n, error });
      await save();
      log(`${o.county}: ${o.from} record ${n} failed: ${error}`);
    }
  }
  await save();
  run.more = next < lines.length || !!run.failed.length;
  run.retryOnly = !!run.stopped || (run.more && next === lines.length);
  if (!run.more) {
    await writeJson(o.receipt, {
      ...run,
      fetched: next - skipped,
    });
    if (!lines.length) await rm(o.runDir, { recursive: true, force: true });
    else await finish();
  }
  return run;
}
