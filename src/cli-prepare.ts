// A run numbers records by line in rows.jsonl. progress.json tracks the
// next new row and failed rows to retry, even after earlier prepared ZIPs
// merge and leave disk. Only completed fetches are visible in prepared/.
// run.json marks the run safe for cleanup.
import {
  link,
  mkdir,
  readFile,
  rename,
  rm,
  stat,
  writeFile,
} from "node:fs/promises";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { readJson, writeJson, type Cli } from "./mortgage-publish.ts";

export type PrepareOptions = {
  county: string;
  state: string;
  dataGroup: string;
  workflowZip: string; // verified by the caller
  params: Record<string, unknown>;
  from: string; // YYYY-MM-DD, inclusive
  to: string; // YYYY-MM-DD, inclusive
  runDir: string;
  cli: Cli;
  cdpUrl?: string;
  minGapMs: number;
  timeoutMs: number;
  limit?: number; // fetch at most this many records in this batch
  resume?: boolean;
  receipt?: string;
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
  county: string;
  state: string;
  dataGroup: string;
  from: string;
  to: string;
  list: ListReport;
  // The site's own total matches what was listed, nothing was cut off and
  // the workflow reported no gaps.
  complete: boolean;
  more: boolean; // another batch is needed
  retryOnly: boolean; // wait for cooldown before that batch
  fetched: number; // this batch, or the total in the final summary
  failed: { record: number; error: string }[];
  stopped?: { reason: "rate_limited"; retryAfterSeconds?: number };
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

const name = (n: number) => String(n).padStart(4, "0");
const short = (value: unknown) => JSON.stringify(value).slice(0, 300);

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

type Progress = {
  list: ListReport;
  next: number;
  ready?: number;
  failed: PrepareRun["failed"];
};

export function validateRange(o: { from: string; to: string }) {
  if (!DATE.test(o.from) || !DATE.test(o.to) || o.from > o.to)
    throw Error(`Invalid date range ${o.from}..${o.to}`);
}

export async function prepareRun(o: PrepareOptions): Promise<PrepareRun> {
  validateRange(o);
  const summaryPath = join(o.runDir, "run.json");
  // The publisher may remove a finished run before the scheduler journals
  // its cursor. Keep a durable receipt outside that run, and link it last.
  async function finish(receipt: string) {
    await link(receipt, summaryPath).catch((e) => {
      if (e.code !== "ENOENT" && e.code !== "EEXIST") throw e;
    });
  }
  if (o.receipt) {
    const done = await readJson<PrepareRun | null>(o.receipt, null);
    if (done) {
      await finish(o.receipt);
      return { ...done, fetched: 0 };
    }
  }
  const log = o.log ?? (() => {});
  const wait = o.wait ?? sleep;
  await mkdir(join(o.runDir, "records"), { recursive: true });
  await mkdir(join(o.runDir, "prepared"), { recursive: true });
  const paramsPath = join(o.runDir, "params.json");
  await writeFile(paramsPath, JSON.stringify(o.params));
  const common = [
    "--prepare-zip",
    o.workflowZip,
    "--params",
    paramsPath,
    "--timeout-ms",
    String(o.timeoutMs),
    ...(o.cdpUrl ? ["--cdp-url", o.cdpUrl] : []),
  ];

  const rowsPath = join(o.runDir, "rows.jsonl");
  const checkpoint = join(o.runDir, "progress.json");
  const saved = o.resume
    ? await readJson<Progress | null>(checkpoint, null)
    : undefined;
  const run: PrepareRun = {
    county: o.county,
    state: o.state,
    dataGroup: o.dataGroup,
    from: o.from,
    to: o.to,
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
  if (!saved) {
    const listed = await o.cli(
      [
        "prepare",
        "list",
        ...common,
        "--from",
        o.from,
        "--to",
        o.to,
        "--output-jsonl",
        rowsPath,
      ],
      o.timeoutMs + 60000,
    );
    if (!listed.ok) {
      run.stopped = rateLimit(listed.report);
      if (run.stopped) return run;
      throw Error("prepare list failed: " + short(listed.report));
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
  const lines = (await readFile(rowsPath, "utf8"))
    .split("\n")
    .filter((line) => line.trim());
  log(`${o.county}: listed ${lines.length} records for ${o.from}..${o.to}`);

  const { list } = run;
  run.complete =
    !list.truncated &&
    !list.gaps.length &&
    list.count === lines.length &&
    (list.listed_count === null || list.listed_count === lines.length) &&
    (list.portal_total === null || list.portal_total === lines.length);
  if (o.resume && !run.complete) return run;
  let next = saved?.next ?? 0;
  const save = (ready?: number) =>
    writeJson(checkpoint, { list, next, failed: run.failed, ready });
  if (o.resume && !saved) await save();
  const staged = (n: number) => join(o.runDir, "records", name(n) + ".zip");
  const deliver = (n: number) =>
    rename(staged(n), join(o.runDir, "prepared", name(n) + ".zip"));
  // Persist progress before the atomic handoff. A missing staged ZIP on
  // restart means it was delivered and may even have been cleaned up.
  if (saved?.ready)
    await deliver(saved.ready).catch((e) => {
      if (e.code !== "ENOENT") throw e;
    });
  // New rows first, then at most one attempt per outstanding failure.
  const total = Math.min(
    lines.length - next + run.failed.length,
    o.limit ?? Infinity,
  );
  for (let i = 0; i < total; i++) {
    if (next && o.minGapMs) await wait(o.minGapMs);
    const fresh = next < lines.length;
    const n = fresh ? next + 1 : run.failed[0].record;
    const record = join(o.runDir, "records", name(n) + ".json");
    await writeFile(record, lines[n - 1]);
    await rm(staged(n), { force: true });
    let result: { ok: boolean; report: unknown };
    try {
      result = await o.cli(
        [
          "prepare",
          "fetch",
          ...common,
          "--input",
          record,
          "--output-zip",
          staged(n),
        ],
        o.timeoutMs + 60000,
      );
    } catch (e) {
      result = { ok: false, report: { error: String(e) } };
    }
    if (!result.ok) run.stopped = rateLimit(result.report);
    if (run.stopped) {
      log(`${o.county}: rate limited at record ${n}; stopping this run`);
      break;
    }
    if (fresh) next++;
    else run.failed.shift();
    if (result.ok) {
      await stat(staged(n));
      if (o.resume) await save(n);
      await deliver(n);
      run.fetched++;
    } else {
      run.failed.push({ record: n, error: short(result.report) });
      if (o.resume) await save();
      log(`${o.county}: record ${n} failed`);
    }
  }
  run.more = next < lines.length || !!run.failed.length;
  run.retryOnly = !!run.stopped || (run.more && next === lines.length);
  if (!o.resume || !run.more) {
    await writeJson(o.receipt ?? summaryPath, {
      ...run,
      fetched: next - run.failed.length,
    });
    if (o.receipt) {
      if (!lines.length) await rm(o.runDir, { recursive: true, force: true });
      else await finish(o.receipt);
    }
  }
  return run;
}
