// The new prepare path. The node does not fetch anything itself: it hands the
// county's workflow ZIP to elephant-cli and keeps whatever comes back.
//
//   prepare list   one date range           -> rows.jsonl, one record per line
//   prepare fetch  one record (one line)    -> prepared/<n>.zip
//
// Everything for one run sits in its own folder on the node's disk:
//
//   <runDir>/rows.jsonl        what `prepare list` found
//   <runDir>/records/<n>.json  each line, as the input to `prepare fetch`
//   <runDir>/prepared/<n>.zip  what `prepare fetch` returned for it
//   <runDir>/run.json          the run's summary
//
// The node makes no decisions about the records: no identity, no "already
// have it" check. A record is numbered by its line in rows.jsonl. The only
// thing the node still owns is the pace: one fetch at a time, at least
// `minGapMs` apart, and it stops the run when the site rate-limits it.
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import type { Cli } from "./mortgage-publish.ts";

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
  limit?: number; // fetch at most this many records (for trial runs)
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
  fetched: number;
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

export async function prepareRun(o: PrepareOptions): Promise<PrepareRun> {
  if (!DATE.test(o.from) || !DATE.test(o.to) || o.from > o.to)
    throw Error(`Invalid date range ${o.from}..${o.to}`);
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
  if (!listed.ok) throw Error("prepare list failed: " + short(listed.report));
  const report = listed.report as Partial<ListReport>;
  const list: ListReport = {
    count: report.count ?? 0,
    portal_total: report.portal_total ?? null,
    listed_count: report.listed_count ?? null,
    truncated: report.truncated ?? false,
    gaps: report.gaps ?? [],
  };
  const lines = (await readFile(rowsPath, "utf8"))
    .split("\n")
    .filter((line) => line.trim());
  log(`${o.county}: listed ${lines.length} records for ${o.from}..${o.to}`);

  const run: PrepareRun = {
    county: o.county,
    state: o.state,
    dataGroup: o.dataGroup,
    from: o.from,
    to: o.to,
    list,
    complete:
      !list.truncated &&
      !list.gaps.length &&
      (list.portal_total === null || list.portal_total === lines.length),
    fetched: 0,
    failed: [],
  };
  const total = Math.min(lines.length, o.limit ?? Infinity);
  for (let i = 0; i < total; i++) {
    if (i > 0) await wait(o.minGapMs);
    const n = i + 1;
    const record = join(o.runDir, "records", name(n) + ".json");
    await writeFile(record, lines[i]);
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
          join(o.runDir, "prepared", name(n) + ".zip"),
        ],
        o.timeoutMs + 60000,
      );
    } catch (e) {
      result = { ok: false, report: { error: String(e) } };
    }
    if (result.ok) {
      run.fetched++;
      continue;
    }
    const failure = result.report as {
      error_kind?: string;
      retry_after_seconds?: number;
    };
    if (failure?.error_kind === "rate_limited") {
      run.stopped = {
        reason: "rate_limited",
        retryAfterSeconds: failure.retry_after_seconds,
      };
      log(`${o.county}: rate limited at record ${n}; stopping this run`);
      break;
    }
    run.failed.push({ record: n, error: short(result.report) });
    log(`${o.county}: record ${n} failed`);
  }
  await writeFile(
    join(o.runDir, "run.json"),
    JSON.stringify(run, null, 2) + "\n",
  );
  return run;
}
