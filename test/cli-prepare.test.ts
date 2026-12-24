import { test, type TestContext } from "node:test";
import assert from "node:assert/strict";
import {
  chmod,
  mkdtemp,
  mkdir,
  readFile,
  readdir,
  rm,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  listRows,
  localCdpUrl,
  prepareRun,
  readList,
} from "../src/cli-prepare.ts";
import { fakePackage } from "./fake-publish.ts";
import {
  builtIn,
  prepareBatch,
  prepareCounty,
  resolveCli,
} from "../src/prepare-cli.ts";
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
  const runDir = extra.runDir ?? (await mkdtemp(join(tmpdir(), "prepare-")));
  const waits: number[] = [];
  const result = await prepareRun({
    county: "duval",
    script: ["--prepare-zip", "/tmp/workflow.zip"],
    params: { portal: "x" },
    from: "2026-12-01",
    to: "2026-12-02",
    runDir,
    receipt: join(runDir, "receipt.json"),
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

test("bounded batches resume the listing after earlier ZIPs have been published", async () => {
  const { cli, calls } = fakeCli(rows);
  const { runDir, result } = await run(cli, { limit: 2 });
  assert.equal(result.fetched, 2);
  assert.equal(result.more, true);
  await assert.rejects(readFile(join(runDir, "run.json")), { code: "ENOENT" });
  await rm(join(runDir, "prepared", "0001.zip"));
  const next = await run(cli, { runDir, limit: 2 });
  assert.equal(next.result.fetched, 1);
  assert.equal(next.result.more, false);
  assert.deepEqual(next.waits, [1500]);
  assert.deepEqual(
    calls.map((c) => c[1]),
    ["list", "fetch", "fetch", "fetch"],
  );
  assert.deepEqual(await readdir(join(runDir, "prepared")), [
    "0002.zip",
    "0003.zip",
  ]);
  const saved = JSON.parse(await readFile(join(runDir, "run.json"), "utf8"));
  assert.equal(saved.fetched, 3);
});

test("failed fetches wait behind new work, rate limits resume at the stopped record", async () => {
  const { cli, calls } = fakeCli(
    rows,
    {},
    {
      1: { error: "unavailable" },
      2: { error_kind: "rate_limited", retry_after_seconds: 42 },
    },
  );
  const { result, runDir } = await run(cli);
  assert.equal(result.stopped?.retryAfterSeconds, 42);
  const next = await run(cli, { runDir, limit: 2 });
  assert.equal(next.result.fetched, 2);
  assert.equal(next.result.more, true);
  assert.equal(next.result.retryOnly, true);
  assert.deepEqual(
    next.result.failed.map((f) => f.record),
    [1],
  );
  const final = await run(cli, { runDir, limit: 2 });
  assert.equal(final.result.more, false);
  assert.equal(final.result.fetched, 1);
  assert.deepEqual(
    calls.slice(1).map((c) => c[c.indexOf("--input") + 1].split("/").pop()),
    ["0001.json", "0002.json", "0002.json", "0003.json", "0001.json"],
  );
});

test("the publisher never sees an in-flight or failed ZIP", async () => {
  const runDir = await mkdtemp(join(tmpdir(), "prepare-"));
  const prepared = join(runDir, "prepared");
  const { cli } = fakeCli(rows.slice(0, 2));
  const observed: string[][] = [];
  const attempt = await run(
    async (args) => {
      const r = await cli(args);
      if (args[1] === "fetch") {
        observed.push(await readdir(prepared));
        if (observed.length === 2) throw Error("download interrupted");
      }
      return r;
    },
    { runDir },
  );
  assert.deepEqual(observed, [[], ["0001.zip"]]);
  assert.deepEqual(await readdir(prepared), ["0001.zip"]);
  assert.equal(attempt.result.failed.length, 1);
});

test("a restart completes an interrupted handoff without listing or fetching twice", async () => {
  const { cli, calls } = fakeCli(rows.slice(0, 1));
  const runDir = await mkdtemp(join(tmpdir(), "prepare-"));
  const zip = join(runDir, "prepared", "0001.zip");
  await mkdir(zip, { recursive: true }); // Block the rename after the download.
  await assert.rejects(run(cli, { runDir }), { code: "EISDIR" });
  await rm(zip, { recursive: true });
  const { result } = await run(cli, { runDir });
  assert.equal(result.more, false);
  assert.deepEqual(JSON.parse(await readFile(zip, "utf8")), rows[0]);
  assert.deepEqual(
    calls.map((c) => c[1]),
    ["list", "fetch"],
  );
});

test("resume re-lists incomplete windows before assigning ZIP numbers", async () => {
  const partial = fakeCli(rows.slice(0, 2), { truncated: true });
  const { runDir, result } = await run(partial.cli);
  assert.equal(result.more, true);
  assert.equal(result.fetched, 0);
  const full = fakeCli(rows);
  const retry = await run(full.cli, { runDir });
  assert.equal(retry.result.fetched, 3);
  assert.equal(retry.result.complete, true);
});

test("a rate limit while listing returns the retry delay and leaves the window open", async () => {
  const { result } = await run(async () => ({
    ok: false,
    report: { error_kind: "rate_limited", retry_after_seconds: 60 },
  }));
  assert.equal(result.stopped?.retryAfterSeconds, 60);
  assert.equal(result.more, true);
  assert.equal(result.complete, false);
});

async function countySetup(t: TestContext) {
  const root = await mkdtemp(join(tmpdir(), "workflow-"));
  const pkg = await fakePackage(root);
  const cwd = process.cwd();
  t.after(async () => {
    process.chdir(cwd);
    await rm(root, { force: true, recursive: true });
  });
  const config = {
    nodeId: "studio",
    storage: { provider: "filesystem", root },
    counties: {
      duval: {
        owner: "studio",
        state: "FL",
        site: "clerk",
        hosts: ["clerk.example"],
        prepare: { workflowZip: pkg.packagePath, sha256: pkg.sha256 },
      },
    },
  };
  const c = {
    ...readConfig(JSON.stringify(config)).counties.duval,
    county: "duval",
  };
  const runDir = join(root, "prepare", "scheduled-2026-12-01");
  const range = { from: "2026-12-01", to: "2026-12-01" };
  process.chdir(root);
  await writeFile("config.yaml", JSON.stringify(config));
  return { c, runDir, range, pkg };
}

test("a scheduled batch uses the verified workflow even when its source is replaced", async (t) => {
  const { c, runDir, range, pkg } = await countySetup(t);
  const before = await readFile(pkg.packagePath);
  const inner = fakeCli(rows.slice(0, 1));
  const cli: Cli = async (args) => {
    if (args[1] === "list") await writeFile(pkg.packagePath, "updated");
    assert.deepEqual(
      await readFile(args[args.indexOf("--prepare-zip") + 1]),
      before,
    );
    return inner.cli(args);
  };
  const result = await prepareBatch(c, runDir, range, { cli });
  assert.equal(result.fetched, 1);
});

test("a completed day stays complete if merge cleanup precedes the scheduler checkpoint", async (t) => {
  const { c, runDir, range } = await countySetup(t);
  const { cli, calls } = fakeCli(rows);
  await prepareBatch(c, runDir, range, { cli });
  await rm(runDir, { recursive: true });
  const resumed = await prepareBatch(c, runDir, range, { cli });
  assert.equal(resumed.fetched, 0);
  assert.equal(resumed.more, false);
  assert.equal(calls.length, 4);
  await assert.rejects(readdir(runDir), { code: "ENOENT" });
});

test("repeating manual --limit progresses through a single date-range listing", async (t) => {
  const { range } = await countySetup(t);
  const { cli, calls } = fakeCli(rows);
  const invoke = () =>
    prepareCounty("config.yaml", "duval", range, { limit: 2, cli }, () => {});
  const first = await invoke();
  const next = await invoke();
  assert.equal(first.runDir, next.runDir);
  assert.equal(next.run.fetched, 1);
  assert.equal(next.run.more, false);
  assert.equal(calls.length, 4);
});

test("invalid manual dates are rejected before deriving any paths from them", async (t) => {
  const { range } = await countySetup(t);
  await assert.rejects(
    prepareCounty(
      "config.yaml",
      "duval",
      { ...range, from: "invalid/directory" },
      { cli: fakeCli(rows).cli },
    ),
    /Invalid date range/,
  );
  await assert.rejects(
    readdir(join("data", "prepare", "duval", "mortgage", "invalid")),
    { code: "ENOENT" },
  );
});

test("a restart after the first fetch failure keeps the listing and the retry queue", async () => {
  const { cli, calls } = fakeCli(rows, {}, { 1: { error: "busy" } });
  const runDir = await mkdtemp(join(tmpdir(), "interrupted-"));
  await assert.rejects(
    run(cli, {
      runDir,
      wait: async () => {
        throw Error("interrupted");
      },
    }),
    /interrupted/,
  );
  const { result } = await run(cli, { runDir, limit: 1 });
  assert.deepEqual(
    calls.map((c) => c[1]),
    ["list", "fetch", "fetch"],
  );
  assert.deepEqual(
    result.failed.map((f) => f.record),
    [1],
  );
  assert.deepEqual(await readdir(join(runDir, "prepared")), ["0002.zip"]);
});

test("a failed listing or a bad date range stops before any fetch", async () => {
  const failing: Cli = async () => ({ ok: false, report: { error: "boom" } });
  const { result } = await run(failing);
  assert.equal(result.retryOnly, true);
  assert.equal(result.complete, false);
  assert.equal(result.fetched, 0);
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

test("a source names the script elephant-cli has built in, with no ZIP on disk", async () => {
  const county = (name: string, state: string, extra: object = {}) => ({
    ...readConfig(
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root: "/tmp/x" },
        counties: {
          [name]: {
            owner: "studio",
            state,
            site: name,
            hosts: ["a.example"],
            backfill: { startFrom: "2026-12-01", through: "2026-11-01" },
            ...extra,
          },
        },
      }),
    ).counties[name],
    county: name,
  });
  const c = county("san-diego-ca", "CA", {
    dataGroup: "Property Improvement",
    prepare: { source: "permits.example.gov", params: { a: 1 } },
  });
  const flags = [
    "--state",
    "CA",
    "--county",
    "san diego",
    "--source",
    "permits.example.gov",
  ];
  assert.deepEqual(builtIn(c), flags);
  const named = { source: "a.example", county: "De Kalb" };
  assert.equal(
    builtIn(county("dekalb-permits", "GA", { prepare: named }))?.[3],
    "De Kalb",
  );
  const sales = county("parcel-sales", "CA", {
    dataGroup: "Sales History",
    fips: "06067",
    prepare: { source: "a.example" },
  });
  assert.equal(builtIn(sales)?.[3], "sacramento");
  const zips = { workflowZip: "/tmp/p.zip", sha256: "b".repeat(64) };
  assert.equal(builtIn(county("duval", "FL", { prepare: zips })), null);

  const { cli, calls } = fakeCli(rows.slice(0, 1));
  const root = await mkdtemp(join(tmpdir(), "built-in-"));
  await prepareBatch(
    c,
    join(root, "run"),
    { from: "2026-12-01", to: "2026-12-01" },
    { cli },
  );
  for (const args of calls) {
    assert.deepEqual(args.slice(2, 8), flags);
    assert.equal(
      args[args.indexOf("--data-group") + 1],
      "Property Improvement",
    );
    assert.ok(!args.includes("--prepare-zip"));
  }
  assert.ok(!(await readdir(root)).includes(".workflows"));
});

test("ELEPHANT_CLI_BIN runs a local elephant-cli build and says so", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "local-cli-"));
  const bin = join(root, "elephant-cli");
  await writeFile(
    bin,
    '#!/bin/sh\n[ "$1" = --version ] && echo "elephant-cli 9.9.9" || echo \'{"ran":true}\'\n',
  );
  await chmod(bin, 0o755);
  process.env.ELEPHANT_CLI_BIN = bin;
  t.after(() => delete process.env.ELEPHANT_CLI_BIN);
  const { cli, version } = await resolveCli(root);
  assert.equal(version, "9.9.9-local");
  assert.deepEqual((await cli(["validate", "x"])).report, { ran: true });
});

test("a list keeps every column as text and is named by its content", async () => {
  const path = join(await mkdtemp(join(tmpdir(), "list-")), "orange.csv");
  const read = async (text: string) => {
    await writeFile(path, text);
    return readList(path);
  };
  const list = await read(
    '\uFEFFparcel_id,address\r\n0012,"1 Test Rd, ""A"""\r\n0013,\r\n\r\n',
  );
  assert.deepEqual(list.rows, [
    { parcel_id: "0012", address: '1 Test Rd, "A"' },
    { parcel_id: "0013", address: "" },
  ]);
  assert.match(list.id, /^list-[0-9a-f]{12}$/);
  assert.notEqual((await read("parcel_id\n1")).id, list.id);
  await assert.rejects(read("parcel_id\n"), /No records/);
  await assert.rejects(read("a,b\n1\n"), /does not match the header/);
  await assert.rejects(read('a\n"x" y\n'), /Invalid CSV/);
});

test("with a list, every row goes to fetch and `prepare list` never runs", async () => {
  const { cli, calls } = fakeCli([]);
  const list = [{ parcel_id: "0012" }, { parcel_id: "0013" }];
  const { result, runDir } = await run(cli, { list, from: "", to: "" });
  assert.deepEqual(
    calls.map((args) => args[1]),
    ["fetch", "fetch"],
  );
  assert.equal(result.fetched, 2);
  assert.equal(result.complete, true);
  assert.deepEqual(
    JSON.parse(await readFile(join(runDir, "prepared", "0001.zip"), "utf8")),
    list[0],
  );
});

for (const resume of [
  "next batch",
  "restart before append",
  "restart after append",
]) {
  test(`list ledger records each delivery once on ${resume}`, async () => {
    const runDir = await mkdtemp(join(tmpdir(), "list-"));
    const ledger = join(runDir, "list-fetched.jsonl");
    const { cli, calls } = fakeCli([]);
    const options = { runDir, list: rows, limit: 1 };
    if (resume === "next batch") await run(cli, options);
    else {
      await assert.rejects(
        run(cli, {
          runDir,
          list: rows,
          wait: async () => {
            throw Error("interrupted");
          },
        }),
        /interrupted/,
      );
      if (resume === "restart before append") await rm(ledger);
    }
    await rm(join(runDir, "prepared", "0001.zip"));
    await run(cli, options);
    await run(cli, options);
    assert.equal(calls.length, rows.length);
    assert.equal(
      await readFile(ledger, "utf8"),
      await readFile(join(runDir, "rows.jsonl"), "utf8"),
    );
  });
}

test("list progress counts distinct inputs and deliveries across edits", async () => {
  const runDir = await mkdtemp(join(tmpdir(), "list-"));
  const prior = [rows[0], rows[0], rows[2]];
  await writeFile(
    join(runDir, "list-fetched.jsonl"),
    prior.map((r) => JSON.stringify(r) + "\n").join(""),
  );
  const list = [rows[0], rows[1], rows[1]];
  const current = await listRows(list, runDir);
  assert.equal(current.rows.size, 2);
  assert.deepEqual(
    [...current.fetched],
    [JSON.stringify(rows[0]), JSON.stringify(rows[2])],
  );
  const { result } = await run(fakeCli([]).cli, { runDir, list });
  assert.equal(result.fetched, 1);
  assert.equal((await listRows(list, runDir)).fetched.size, 3);
});

test("failed list logs stdout and stderr once without returning them to Restate", async (t) => {
  const warn = t.mock.method(console, "warn", () => {});
  const dir = await mkdtemp(join(tmpdir(), "list-error-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const bin = join(dir, "elephant-cli");
  await writeFile(
    bin,
    `#!/bin/sh
echo '{"error_kind":"upstream","token":"SECRET"}'
echo 'Authorization: Basic SECRET' >&2
echo '${"x".repeat(400)}late detail' >&2
exit 3
`,
    { mode: 0o755 },
  );
  const { result } = await run(elephantCli(bin), { runDir: dir });
  assert.equal(warn.mock.callCount(), 1);
  const line = String(warn.mock.calls[0].arguments[0]);
  assert.match(line, /duval.*list.*upstream.*late detail/);
  assert.doesNotMatch(line, /SECRET|\n/);
  assert.doesNotMatch(JSON.stringify(result), /late detail|SECRET/);
});

test("listing diagnostics keep the reason and first cause within 4 KiB", async (t) => {
  const warn = t.mock.method(console, "warn", () => {});
  await run(async () => ({
    ok: false,
    report: {
      metadata: "é".repeat(9000),
      error_kind: "upstream",
      error: "fetch failed",
      cause: "connection reset",
    },
  }));
  const line = String(warn.mock.calls[0].arguments[0]);
  assert.ok(Buffer.byteLength(line) <= 4096);
  for (const detail of ["upstream", "fetch failed", "connection reset"])
    assert.ok(line.includes(detail));
});
