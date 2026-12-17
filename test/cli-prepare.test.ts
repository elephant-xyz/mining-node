import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, mkdir, readFile, readdir, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { localCdpUrl, prepareRun } from "../src/cli-prepare.ts";
import { supportsPrepare } from "../src/prepare-cli.ts";
import { readConfig } from "../src/config.ts";
import { elephantCli, type Cli } from "../src/mortgage-publish.ts";

// A stand-in for elephant-cli: `prepare list` writes the given rows,
// `prepare fetch` writes a ZIP-shaped file holding its input record, or
// answers with the scripted failure for that record.
function fakeCli(
  rows: object[],
  report: object = {},
  failures: Record<number, object | Error> = {},
) {
  const calls: string[][] = [];
  let fetches = 0;
  const cli: Cli = async (args) => {
    calls.push(args);
    const at = (flag: string) => args[args.indexOf(flag) + 1];
    if (args[1] === "list") {
      await writeFile(
        at("--output-jsonl"),
        rows.map((r) => JSON.stringify(r) + "\n").join(""),
      );
      return {
        ok: true,
        report: { count: rows.length, gaps: [], truncated: false, ...report },
      };
    }
    const failure = failures[++fetches];
    if (failure instanceof Error) throw failure;
    if (failure) return { ok: false, report: failure };
    await writeFile(at("--output-zip"), await readFile(at("--input")));
    return { ok: true, report: { command: "prepare", operation: "fetch" } };
  };
  return { cli, calls };
}

async function run(
  cli: Cli,
  extra: Partial<Parameters<typeof prepareRun>[0]> = {},
) {
  const runDir = await mkdtemp(join(tmpdir(), "prepare-"));
  const waits: number[] = [];
  const result = await prepareRun({
    county: "duval",
    state: "FL",
    dataGroup: "Permit",
    workflowZip: "/tmp/workflow.zip",
    params: { portal: "x" },
    from: "2026-12-01",
    to: "2026-12-02",
    runDir,
    cli,
    minGapMs: 1500,
    timeoutMs: 300000,
    wait: async (ms) => waits.push(ms),
    ...extra,
  });
  return { result, runDir, waits };
}

const rows = [{ url: "https://a/1" }, { url: "https://a/2" }, { url: "x" }];

test("lists a date range, then fetches every record into its own ZIP", async () => {
  const { cli, calls } = fakeCli(rows, { portal_total: 3 });
  const { result, runDir, waits } = await run(cli, {
    cdpUrl: "ws://127.0.0.1:9222/devtools/browser/abc",
  });
  assert.equal(result.fetched, 3);
  assert.equal(result.complete, true);
  assert.deepEqual(result.failed, []);
  assert.deepEqual(await readdir(join(runDir, "prepared")), [
    "0001.zip",
    "0002.zip",
    "0003.zip",
  ]);
  // Whatever the record was, it went to fetch unchanged.
  assert.deepEqual(
    JSON.parse(await readFile(join(runDir, "prepared", "0002.zip"), "utf8")),
    rows[1],
  );
  assert.deepEqual(calls[0].slice(0, 2), ["prepare", "list"]);
  for (const args of calls) {
    assert.equal(args[args.indexOf("--prepare-zip") + 1], "/tmp/workflow.zip");
    assert.equal(
      args[args.indexOf("--cdp-url") + 1],
      "ws://127.0.0.1:9222/devtools/browser/abc",
    );
  }
  assert.deepEqual(
    calls[0].slice(calls[0].indexOf("--from"), calls[0].indexOf("--from") + 4),
    ["--from", "2026-12-01", "--to", "2026-12-02"],
  );
  assert.deepEqual(
    JSON.parse(await readFile(join(runDir, "params.json"), "utf8")),
    { portal: "x" },
  );
  // One fetch at a time, spaced by the county's pacing.
  assert.deepEqual(waits, [1500, 1500]);
  const saved = JSON.parse(await readFile(join(runDir, "run.json"), "utf8"));
  assert.equal(saved.dataGroup, "Permit");
  assert.equal(saved.fetched, 3);
});

test("without a browser the CLI gets no --cdp-url", async () => {
  const { cli, calls } = fakeCli(rows.slice(0, 1));
  await run(cli);
  assert.ok(calls.every((args) => !args.includes("--cdp-url")));
});

test("an incomplete listing is reported, not hidden", async () => {
  for (const report of [
    { portal_total: 5 },
    { truncated: true },
    { gaps: ["2026-12-02"] },
  ]) {
    const { result } = await run(fakeCli(rows, report).cli);
    assert.equal(result.complete, false, JSON.stringify(report));
  }
});

test("a failed record is recorded and the run goes on", async () => {
  const { cli } = fakeCli(
    rows,
    {},
    {
      2: { error: "selector not found" },
      3: new Error("elephant-cli prepare could not run"),
    },
  );
  const { result, runDir } = await run(cli);
  assert.equal(result.fetched, 1);
  assert.deepEqual(
    result.failed.map((f) => f.record),
    [2, 3],
  );
  assert.match(result.failed[0].error, /selector not found/);
  assert.deepEqual(await readdir(join(runDir, "prepared")), ["0001.zip"]);
});

test("a rate limit stops the run and keeps the site's retry time", async () => {
  const { cli, calls } = fakeCli(
    rows,
    {},
    {
      2: { error_kind: "rate_limited", retry_after_seconds: 900 },
    },
  );
  const { result } = await run(cli);
  assert.equal(result.fetched, 1);
  assert.deepEqual(result.stopped, {
    reason: "rate_limited",
    retryAfterSeconds: 900,
  });
  assert.equal(calls.length, 3); // list, fetch 1, fetch 2; never fetch 3
});

test("--limit fetches only the first records", async () => {
  const { cli } = fakeCli(rows);
  const { result } = await run(cli, { limit: 2 });
  assert.equal(result.fetched, 2);
});

test("a failed listing or a bad date range stops before any fetch", async () => {
  const failing: Cli = async () => ({ ok: false, report: { error: "boom" } });
  await assert.rejects(run(failing), /prepare list failed/);
  await assert.rejects(
    run(fakeCli(rows).cli, { from: "2026-12-03", to: "2026-12-01" }),
    /Invalid date range/,
  );
});

test("the browser endpoint comes only from the profile's own loopback port", async () => {
  const profile = await mkdtemp(join(tmpdir(), "profile-"));
  await writeFile(
    join(profile, "DevToolsActivePort"),
    "9333\n/devtools/browser/0f3a-11\n",
  );
  assert.equal(
    await localCdpUrl(profile),
    "ws://127.0.0.1:9333/devtools/browser/0f3a-11",
  );
  await writeFile(join(profile, "DevToolsActivePort"), "9333\nhttp://evil\n");
  await assert.rejects(localCdpUrl(profile), /Invalid local Chrome endpoint/);
  await mkdir(join(profile, "x"));
  await assert.rejects(localCdpUrl(join(profile, "x")));
});

test("prepare needs elephant-cli 2.5.0 or later", () => {
  for (const v of ["2.5.0", "2.5.3", "2.10.0", "3.0.0"])
    assert.ok(supportsPrepare(v), v);
  for (const v of ["2.4.9", "2.2.0", "1.9.9"])
    assert.ok(!supportsPrepare(v), v);
});

test("a county names its prepare workflow and the block is strict", () => {
  const base = {
    owner: "studio",
    state: "FL",
    site: "acclaim",
    hosts: ["or.duvalclerk.com"],
    docTypes: ["MTG"],
    packagePath: "/tmp/duval.zip",
    sha256: "a".repeat(64),
  };
  const load = (prepare: object) =>
    readConfig(
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root: "/tmp/test" },
        counties: { duval: { ...base, prepare } },
      }),
    ).counties.duval.prepare;
  assert.deepEqual(
    load({ workflowZip: "/tmp/permits.zip", sha256: "b".repeat(64) }),
    {
      workflowZip: "/tmp/permits.zip",
      sha256: "b".repeat(64),
      params: {},
      timeoutMs: 300000,
    },
  );
  assert.throws(() =>
    load({ workflowZip: "relative.zip", sha256: "b".repeat(64) }),
  );
  assert.throws(() =>
    load({ workflowZip: "/tmp/p.zip", sha256: "b".repeat(64), extra: 1 }),
  );
});

test("the CLI wrapper returns a prepare failure's report instead of throwing", async () => {
  const dir = await mkdtemp(join(tmpdir(), "fake-cli-"));
  const bin = join(dir, "elephant-cli");
  // elephant-cli 2.5.0 exits 2 for a failed workflow, report on stdout.
  await writeFile(
    bin,
    `#!/bin/sh
case "$2" in
  prepare) echo '{"command":"prepare","error_kind":"rate_limited","retry_after_seconds":900}'; exit 2 ;;
  *) echo '{"command":"hash","error":"disk full"}'; exit 2 ;;
esac
`,
    { mode: 0o755 },
  );
  const cli = elephantCli(bin);
  assert.deepEqual(await cli(["prepare", "fetch"]), {
    ok: false,
    report: {
      command: "prepare",
      error_kind: "rate_limited",
      retry_after_seconds: 900,
    },
  });
  // Other commands still treat exit 2 as "could not run".
  await assert.rejects(cli(["hash"]), /could not run/);
});
