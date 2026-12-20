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
import { isCanonicalProxyUrl } from "./config.ts";
import { readJson, writeJson, short, type Cli } from "./mortgage-publish.ts";

// ponytail: per-advance cache avoids O(N) re-reads of rows.jsonl and
// list-fetched.jsonl on each limit:1 streaming step for huge county CSVs.
export type PrepareSession = {
  lines?: string[];
  fetched?: Set<string>;
  initialFailed?: number;
  failedConsumed?: number;
};

export type PrepareOptions = {
  county: string;
  script: string[]; // the flags that name the workflow: a verified ZIP, or a built-in source
  params: Record<string, unknown>;
  from: string; // YYYY-MM-DD, inclusive
  to: string; // YYYY-MM-DD, inclusive
  list?: object[]; // the records to fetch, instead of listing the dates
  session?: PrepareSession;
  runDir: string;
  cli: Cli;
  cdpUrl?: string;
  sourceProxy?: string;
  minGapMs: number;
  timeoutMs: number;
  limit?: number; // fetch at most this many records in this batch
  receipt: string;
  onDelivered?: (record: {
    recordIndex: number;
    row: string;
    archivePath: string;
  }) => Promise<void>;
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
  stopped?: {
    reason: "rate_limited" | "proxy_error";
    retryAfterSeconds?: number;
    error?: string;
  };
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

function rateLimit(report: unknown): PrepareRun["stopped"] {
  const failure = report as {
    error_kind?: string;
    retry_after_seconds?: number;
  };
  if (failure?.error_kind === "rate_limited")
    return {
      reason: "rate_limited",
      retryAfterSeconds: failure.retry_after_seconds,
    };
}

const PROXY_KIND_RE = /proxy|socks|route/i;
const PROXY_ERROR_RE =
  /--source-proxy|\bsocks5?h?\b|\bproxy\b|\beconnrefused\b|connection refused/i;

function proxyDetail(report: unknown): string {
  const raw = (report as { error?: unknown } | null)?.error;
  return typeof raw === "string" && raw.trim() ? raw.trim() : short(report);
}

function isProxyReport(report: unknown): boolean {
  const failure = report as { error_kind?: unknown; error?: unknown } | null;
  if (
    typeof failure?.error_kind === "string" &&
    PROXY_KIND_RE.test(failure.error_kind)
  )
    return true;
  return (
    typeof failure?.error === "string" && PROXY_ERROR_RE.test(failure.error)
  );
}

function loopbackPortReachable(
  sourceProxy: string,
  timeoutMs = 1000,
): Promise<boolean> {
  const port = Number(sourceProxy.slice("socks5://127.0.0.1:".length));
  return new Promise((resolve) => {
    let settled = false;
    const finish = (ok: boolean) => {
      if (settled) return;
      settled = true;
      socket.destroy();
      resolve(ok);
    };
    const socket = createConnection({ host: "127.0.0.1", port });
    socket.setTimeout(timeoutMs);
    socket.once("connect", () => finish(true));
    socket.once("timeout", () => finish(false));
    socket.once("error", () => finish(false));
  });
}

async function stopReason(
  result: { report: unknown; threw?: boolean },
  sourceProxy?: string,
): Promise<PrepareRun["stopped"]> {
  const limited = rateLimit(result.report);
  if (limited) return limited;
  if (!sourceProxy) return undefined;
  if (result.threw || isProxyReport(result.report))
    return {
      reason: "proxy_error",
      error: `Source proxy failed: ${proxyDetail(result.report)}`.slice(0, 300),
    };
  if (!(await loopbackPortReachable(sourceProxy)))
    return {
      reason: "proxy_error",
      error:
        `Source proxy unreachable (${sourceProxy}): ${proxyDetail(result.report)}`.slice(
          0,
          300,
        ),
    };
}

export type Progress = {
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

// The list: one record per CSV row, named by the header. Every value stays
// text, so a parcel number keeps its leading zeros.
export async function readList(path: string) {
  const text = (await readFile(path, "utf8")).replace(/^\uFEFF/, "");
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
    id: "list-" + createHash("sha256").update(text).digest("hex").slice(0, 12),
    rows: rows.map((r) =>
      Object.fromEntries(header.map((name, i) => [name.trim(), r[i]])),
    ),
  };
}

export async function fetchedRows(path: string) {
  const text = await readFile(path, "utf8").catch((e) => {
    if (e.code !== "ENOENT") throw e;
    return "";
  });
  return new Set(text.split("\n").filter(Boolean));
}

const uniqueRows = (list: object[]) =>
  new Set(list.map((row) => JSON.stringify(row)));

export async function listRows(list: object[], completedDir: string) {
  const rows = uniqueRows(list);
  const fetched = await fetchedRows(join(completedDir, "list-fetched.jsonl"));
  return { rows, fetched };
}

export async function prepareRun(o: PrepareOptions): Promise<PrepareRun> {
  if (!o.list) validateRange(o);
  if (o.sourceProxy !== undefined && !isCanonicalProxyUrl(o.sourceProxy))
    throw Error("Invalid loopback SOCKS5 proxy URL");
  if (o.session) {
    o.session.initialFailed = 0;
    o.session.failedConsumed = 0;
  }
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
  const paramsPath = join(o.runDir, "params.json");
  await writeFile(paramsPath, JSON.stringify(o.params));
  const common = [
    ...o.script,
    "--params",
    paramsPath,
    "--timeout-ms",
    String(o.timeoutMs),
    ...(o.cdpUrl ? ["--cdp-url", o.cdpUrl] : []),
    ...(o.sourceProxy ? ["--source-proxy", o.sourceProxy] : []),
  ];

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
  const prepare = (operation: string, ...args: string[]) =>
    o
      .cli(["prepare", operation, ...common, ...args], o.timeoutMs + 60000)
      .then((res) => ({ ...res, threw: false }))
      .catch((e) => ({ ok: false, threw: true, report: { error: String(e) } }));
  // An edited list must not publish a record twice, so fetch only new rows.
  const fetchedPath = join(dirname(o.receipt), "list-fetched.jsonl");
  const fetched =
    o.list && (o.session?.fetched ?? (await fetchedRows(fetchedPath)));
  if (o.session && fetched) o.session.fetched = fetched;
  let lines = saved ? o.session?.lines : undefined;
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
      run.stopped = await stopReason(listed, o.sourceProxy);
      log(
        `${o.county}: list ${o.from}..${o.to} failed: ${short(listed.report)}`,
      );
      return run;
    }
    const report = listed.report as Partial<ListReport>;
    run.list = {
      count: report.count ?? 0,
      portal_total: report.portal_total ?? null,
      listed_count: report.listed_count ?? null,
      truncated: report.truncated ?? false,
      gaps: report.gaps ?? [],
    };
  }
  lines ??= (await readFile(rowsPath, "utf8"))
    .split("\n")
    .filter((line) => line.trim());

  const { list } = run;
  run.complete =
    !list.truncated &&
    !list.gaps.length &&
    list.count === lines.length &&
    (list.listed_count === null || list.listed_count === lines.length) &&
    (list.portal_total === null || list.portal_total === lines.length);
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
  if (o.session) o.session.lines = lines;
  const staged = (n: number) =>
    join(o.runDir, "records", recordStem(n) + ".zip");
  const deliver = async (n: number) => {
    const archivePath = join(o.runDir, "prepared", recordStem(n) + ".zip");
    await rename(staged(n), archivePath).catch((e) => {
      if (e.code !== "ENOENT" || n !== saved?.ready) throw e;
    });
    const row = lines[n - 1];
    await o.onDelivered?.({ recordIndex: n, row, archivePath });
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
  // New rows first, then at most one attempt per outstanding failure.
  if (o.session) o.session.initialFailed = run.failed.length;
  const total = lines.length - next + run.failed.length;
  let attempts = 0;
  for (let i = 0; i < total; i++) {
    const fresh = next < lines.length;
    const n = fresh ? next + 1 : run.failed[0].record;
    // Another list may have delivered this row while this run was paused.
    if (fetched?.has(lines[n - 1])) {
      if (fresh) next++;
      else {
        run.failed.shift();
        if (o.session) o.session.failedConsumed!++;
      }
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
    if (!result.ok) run.stopped = await stopReason(result, o.sourceProxy);
    if (run.stopped) {
      log(
        run.stopped.reason === "rate_limited"
          ? `${o.county}: rate limited at record ${n}; stopping this run`
          : `${o.county}: ${run.stopped.error} at record ${n}; stopping this run`,
      );
      break;
    }
    if (fresh) next++;
    else {
      run.failed.shift();
      if (o.session) o.session.failedConsumed!++;
    }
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
