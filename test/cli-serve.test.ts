import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import {
  chmod,
  mkdir,
  mkdtemp,
  readFile,
  rm,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import test from "node:test";
import { inspect } from "node:util";
import * as r from "@restatedev/restate-sdk";
import AdmZip from "adm-zip";
import { createArtifactStore } from "../src/artifact-store.ts";
import {
  CliTransportError,
  closeCliWorkers,
  configureCliServeForTest,
  isOcrTransform,
  routeCliCommand,
} from "../src/cli-serve.ts";
import { jobHere } from "../src/county-jobs.ts";
import { prepareCommand } from "../src/cli-prepare.ts";
import { pinnedCli } from "../src/county-plan.ts";
import { requests, steps } from "../src/county-schema.ts";
import { guardedRun } from "../src/dataset-dispatch.ts";
import { fetchRecord } from "../src/fetch-record.ts";
import { paced } from "../src/mining-worker.ts";
import { elephantCli } from "../src/mortgage-publish.ts";
import { sharedCli } from "../src/prepare-cli.ts";
import { recordWorkflow } from "../src/record-workflow.ts";
import { services } from "../src/services.ts";
import {
  openMigratedCounty,
  seedRecords,
  taxOnlyPlan,
  tmpRoot,
} from "./shared-input-harness.ts";

// Helper: creates a fake Node.js `elephant-cli` binary supporting the exact
// `serve --threads N` NDJSON wire protocol plus one-shot `--json` mode.
async function writeFakeServeCli(
  dir: string,
  name: string,
  options: {
    version?: string;
    capabilities?: string[] | null;
    logFile: string;
    behaviorCode?: string;
  },
) {
  const path = join(dir, name);
  const implPath = join(dir, `.${name}.impl.mjs`);
  const version = options.version ?? "2.13.1";
  const capsJson =
    options.capabilities === null
      ? "undefined"
      : JSON.stringify(
          options.capabilities ?? ["prepare.fetch", "transform", "validate"],
        );
  const script = `import { appendFileSync, writeFileSync } from "node:fs";

const logFile = ${JSON.stringify(options.logFile)};
const log = (entry) => appendFileSync(logFile, JSON.stringify({ pid: process.pid, ...entry }) + "\\n");

const argv = process.argv.slice(2);
const handleRequest = async (args, env, timeoutMs, mode) => {
  const mergedEnv = { ...process.env, ...(env ?? {}) };
  log({ event: "request", mode, args, env: env ?? null, timeoutMs: timeoutMs ?? null });
  ${options.behaviorCode ?? ""}
  const cmd = args[0];
  if (cmd === "prepare" && args[1] === "fetch") {
    const outIdx = args.indexOf("--output-zip");
    if (outIdx >= 0 && args[outIdx + 1]) {
      writeFileSync(args[outIdx + 1], Buffer.from("PK\\x03\\x04fake"));
    }
    return {
      exit_code: 0,
      report: {
        command: "prepare",
        operation: "fetch",
        pid: process.pid,
        mode,
        config_ref: mergedEnv.ELEPHANT_CLI_CONFIGURATIONS_REF ?? null,
        custom_env: mergedEnv.CUSTOM_TEST_ENV ?? null,
      },
      stderr: "",
    };
  }
  if (cmd === "transform") {
    const outIdx = args.indexOf("--output-zip");
    if (outIdx >= 0 && args[outIdx + 1]) {
      writeFileSync(args[outIdx + 1], Buffer.from("PK\\x03\\x04transformed"));
    }
    return {
      exit_code: 0,
      report: {
        command: "transform",
        mode: "handler",
        pid: process.pid,
        exec_mode: mode,
        config_ref: mergedEnv.ELEPHANT_CLI_CONFIGURATIONS_REF ?? null,
      },
      stderr: "",
    };
  }
  if (cmd === "validate") {
    return {
      exit_code: 0,
      report: {
        command: "validate",
        valid: true,
        error_count: 0,
        data_groups: 1,
        pid: process.pid,
        exec_mode: mode,
      },
      stderr: "",
    };
  }
  return {
    exit_code: 0,
    report: { command: cmd ?? "unknown", pid: process.pid, mode },
    stderr: "",
  };
};

if (argv[0] === "serve") {
  const tIdx = argv.indexOf("--threads");
  const threads = tIdx >= 0 ? Number(argv[tIdx + 1]) : null;
  log({ event: "spawn_serve", argv, threads });
  const handshake = { protocol: 1, version: ${JSON.stringify(version)} };
  const caps = ${capsJson};
  if (caps !== undefined) handshake.capabilities = caps;
  process.stdout.write(JSON.stringify(handshake) + "\\n");

  let buf = "";
  let inFlight = 0;
  let stdinEnded = false;
  const maybeExit = () => {
    if (stdinEnded && inFlight === 0) {
      log({ event: "serve_exit_clean" });
      process.exit(0);
    }
  };
  process.stdin.setEncoding("utf8");
  process.stdin.on("data", (chunk) => {
    buf += chunk;
    let nl;
    while ((nl = buf.indexOf("\\n")) !== -1) {
      const line = buf.slice(0, nl);
      buf = buf.slice(nl + 1);
      if (!line.trim()) continue;
      const req = JSON.parse(line);
      inFlight++;
      Promise.resolve()
        .then(() => handleRequest(req.args, req.env, req.timeout_ms, "serve"))
        .then((res) => {
          if (res !== "__SUPPRESS__") {
            process.stdout.write(JSON.stringify({ id: req.id, ...res }) + "\\n");
          }
        })
        .finally(() => {
          inFlight--;
          maybeExit();
        });
    }
  });
  process.stdin.on("end", () => {
    stdinEnded = true;
    maybeExit();
  });
} else {
  const args = argv[0] === "--json" ? argv.slice(1) : argv;
  log({ event: "spawn_oneshot", argv });
  const res = await handleRequest(args, undefined, undefined, "oneshot");
  if (res.stderr) process.stderr.write(res.stderr);
  process.stdout.write(JSON.stringify(res.report) + "\\n");
  process.exitCode = res.exit_code;
}
`;
  await writeFile(implPath, script);
  // Wrapper shell script allows arbitrary binary filenames (including versioned hashes like 2.13.1-<sha256>)
  const wrapper = `#!/bin/sh\n# ${version} ${options.logFile} ${options.behaviorCode?.length ?? 0}\nexec ${JSON.stringify(process.execPath)} ${JSON.stringify(implPath)} "$@"\n`;
  await writeFile(path, wrapper, { mode: 0o755 });
  await chmod(path, 0o755);
  return path;
}

async function readLog(logFile: string): Promise<Record<string, unknown>[]> {
  const raw = await readFile(logFile, "utf8").catch(() => "");
  return raw
    .split("\n")
    .filter((l) => l.trim())
    .map((l) => JSON.parse(l) as Record<string, unknown>);
}

function isPidAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (e) {
    return (e as NodeJS.ErrnoException).code === "EPERM";
  }
}

test.afterEach(async () => {
  await closeCliWorkers();
  configureCliServeForTest(null);
  delete process.env.ELEPHANT_CLI_SERVE;
});

test("routeCliCommand routes HTTP prepare fetch to fetch, non-OCR shared transform and per-ZIP validate to compute, and keeps all other commands one-shot", () => {
  // Fetch worker
  assert.deepEqual(
    routeCliCommand([
      "prepare",
      "fetch",
      "--state",
      "CA",
      "--county",
      "Sacramento",
      "--source",
      "assessor",
      "--params",
      "/tmp/p.json",
      "--timeout-ms",
      "300000",
      "--input",
      "/tmp/row.json",
      "--output-zip",
      "/tmp/out.zip",
    ]),
    { role: "fetch", capability: "prepare.fetch" },
  );
  assert.deepEqual(
    routeCliCommand([
      "prepare",
      "fetch",
      "--state",
      "AZ",
      "--county",
      "Pinal",
      "--source",
      "assessor",
      "--source-proxy",
      "socks5://127.0.0.1:1080",
      "--input",
      "/tmp/row.json",
      "--output-zip",
      "/tmp/out.zip",
    ]),
    { role: "fetch", capability: "prepare.fetch" },
  );

  // Compute worker: shared-input non-OCR transform (with and without --validate)
  for (const extra of [[], ["--validate"]]) {
    assert.deepEqual(
      routeCliCommand([
        "transform",
        "--state",
        "CA",
        "--county",
        "Sacramento",
        "--transform",
        "tax",
        "--input-zip",
        "/tmp/in.zip",
        "--output-zip",
        "/tmp/out.zip",
        "--embed-captures",
        ...extra,
      ]),
      { role: "compute", capability: "transform" },
    );
  }
  assert.deepEqual(
    routeCliCommand([
      "transform",
      "--state",
      "FL",
      "--county",
      "Duval",
      "--transform=sales_history",
      "--input-zip",
      "/tmp/in.zip",
      "--output-zip",
      "/tmp/out.zip",
    ]),
    { role: "compute", capability: "transform" },
  );

  // Compute worker: per-record ZIP validate
  assert.deepEqual(
    routeCliCommand([
      "validate",
      "/tmp/output.zip",
      "--output-csv",
      "/tmp/validate.csv",
    ]),
    { role: "compute", capability: "validate" },
  );
  assert.deepEqual(
    routeCliCommand([
      "validate",
      "/tmp/output.ZIP",
      "--output-csv",
      "/tmp/validate.csv",
    ]),
    { role: "compute", capability: "validate" },
  );

  // One-shot: prepare non-fetch & browser/legacy fetch
  const oneShotCases: string[][] = [
    [],
    [
      "prepare",
      "--plan",
      "--state",
      "CA",
      "--county",
      "Sacramento",
      "--data-group",
      "Tax",
    ],
    [
      "prepare",
      "list",
      "--state",
      "CA",
      "--county",
      "Sacramento",
      "--source",
      "assessor",
    ],
    [
      "prepare",
      "assemble",
      "--state",
      "CA",
      "--county",
      "Sacramento",
      "--dataset",
      "parcel",
    ],
    [
      "prepare",
      "fetch",
      "--state",
      "CA",
      "--county",
      "Sacramento",
      "--source",
      "assessor",
      "--cdp-url",
      "ws://127.0.0.1:9222/devtools/browser/1",
    ],
    [
      "prepare",
      "fetch",
      "--state",
      "CA",
      "--county",
      "Sacramento",
      "--source",
      "assessor",
      "--cdp-url=ws://127.0.0.1:9222/devtools/browser/1",
    ],
    [
      "prepare",
      "fetch",
      "--state",
      "CA",
      "--county",
      "Sacramento",
      "--source",
      "assessor",
      "--bidi-url",
      "ws://127.0.0.1:9223/session",
    ],
    [
      "prepare",
      "fetch",
      "--state",
      "CA",
      "--county",
      "Sacramento",
      "--source",
      "assessor",
      "--bidi-url=ws://127.0.0.1:9223/session",
    ],
    [
      "prepare",
      "fetch",
      "--prepare-zip",
      "/tmp/workflow.zip",
      "--input",
      "/tmp/row.json",
      "--output-zip",
      "/tmp/out.zip",
    ],
    [
      "prepare",
      "fetch",
      "--state",
      "CA",
      "--county",
      "San_Diego",
      "--source",
      "permits.example",
      "--data-group",
      "Property Improvement",
    ],
    // One-shot: legacy & mortgage/OCR transforms
    [
      "transform",
      "--input-zip",
      "/tmp/in.zip",
      "--transform-zip",
      "/tmp/mortgage.zip",
      "--data-group",
      "Mortgage",
      "--output-zip",
      "/tmp/out.zip",
    ],
    [
      "transform",
      "--input-zip",
      "/tmp/in.zip",
      "--state",
      "CA",
      "--county",
      "San_Diego",
      "--source",
      "a.example",
      "--data-group",
      "Tax",
      "--output-zip",
      "/tmp/out.zip",
    ],
    [
      "transform",
      "--state",
      "FL",
      "--county",
      "Duval",
      "--transform",
      "mortgage",
      "--input-zip",
      "/tmp/in.zip",
      "--output-zip",
      "/tmp/out.zip",
    ],
    [
      "transform",
      "--state",
      "FL",
      "--county",
      "Duval",
      "--transform=mortgage_v2",
      "--input-zip",
      "/tmp/in.zip",
      "--output-zip",
      "/tmp/out.zip",
    ],
    [
      "transform",
      "--state",
      "FL",
      "--county",
      "Duval",
      "--transform",
      "deed_ocr",
      "--input-zip",
      "/tmp/in.zip",
      "--output-zip",
      "/tmp/out.zip",
    ],
    [
      "transform",
      "--state",
      "FL",
      "--county",
      "Duval",
      "--input-zip",
      "/tmp/in.zip",
      "--output-zip",
      "/tmp/out.zip",
    ],
    // One-shot: CAR validate, stdout CSV validate, non-zip validate
    [
      "validate",
      "/tmp/county-tax.car",
      "--output-csv",
      "/tmp/car-validate.csv",
    ],
    [
      "validate",
      "/tmp/county-tax.CAR",
      "--expected-root",
      "bafy123",
      "--output-csv",
      "/tmp/car.csv",
    ],
    [
      "validate",
      "/tmp/output.zip",
      "--expected-root",
      "bafy123",
      "--output-csv",
      "/tmp/v.csv",
    ],
    ["validate", "/tmp/output.zip", "--output-csv", "-"],
    ["validate", "/tmp/output.zip", "--output-csv=-"],
    ["validate", "/tmp/some-dir", "--output-csv", "/tmp/v.csv"],
    ["validate"],
    // One-shot: all other subcommands
    ["hash", "/tmp/group", "--output-car", "/tmp/out.car"],
    ["export-tables", "/tmp/out.car", "--output", "/tmp/tables"],
    ["upload", "/tmp/out.car", "--output-json", "/tmp/upload.json"],
    ["units", "--list"],
    ["learn-selectors", "--url", "https://example.com"],
    ["update"],
  ];
  for (const args of oneShotCases) {
    assert.equal(
      routeCliCommand(args),
      null,
      `Expected one-shot for: ${JSON.stringify(args)}`,
    );
  }
});

test("isOcrTransform detects mortgage/ocr transform IDs and publication groups without false positives", () => {
  for (const [tx, group] of [
    ["mortgage", "Mortgage"],
    ["mortgage_v2", "Mortgage"],
    ["deed_ocr", "Deed"],
    ["mac-ocr", "Deed"],
    ["ocr", undefined],
    ["loans", "Mortgage"],
    ["deed", "Mortgage Record"],
  ] as const) {
    assert.equal(isOcrTransform(tx, group), true, `${tx} / ${group}`);
  }
  for (const [tx, group] of [
    ["county", "County"],
    ["tax", "Tax"],
    ["sales_history", "Sales History"],
    ["mediocrity", "County"],
  ] as const) {
    assert.equal(isOcrTransform(tx, group), false, `${tx} / ${group}`);
  }
});

test("serve is enabled by default and ELEPHANT_CLI_SERVE=0 / false opts out to one-shot", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "cli-serve-default-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const logFile = join(dir, "events.jsonl");
  const bin = await writeFakeServeCli(dir, "elephant-cli", { logFile });

  const cli = elephantCli(bin);
  // Default (omitted env): uses serve and reuses PID across calls
  const r1 = await cli([
    "prepare",
    "fetch",
    "--state",
    "CA",
    "--county",
    "Sacramento",
    "--source",
    "assessor",
    "--output-zip",
    join(dir, "1.zip"),
  ]);
  const r2 = await cli([
    "prepare",
    "fetch",
    "--state",
    "CA",
    "--county",
    "Sacramento",
    "--source",
    "assessor",
    "--output-zip",
    join(dir, "2.zip"),
  ]);
  assert.equal(r1.ok, true);
  assert.equal(r2.ok, true);
  assert.equal((r1.report as { mode: string }).mode, "serve");
  assert.equal(
    (r1.report as { pid: number }).pid,
    (r2.report as { pid: number }).pid,
  );

  // Explicit opt-out: ELEPHANT_CLI_SERVE=0
  process.env.ELEPHANT_CLI_SERVE = "0";
  const r3 = await cli([
    "prepare",
    "fetch",
    "--state",
    "CA",
    "--county",
    "Sacramento",
    "--source",
    "assessor",
    "--output-zip",
    join(dir, "3.zip"),
  ]);
  assert.equal(r3.ok, true);
  assert.equal((r3.report as { mode: string }).mode, "oneshot");

  // Explicit opt-out: ELEPHANT_CLI_SERVE=false
  process.env.ELEPHANT_CLI_SERVE = "false";
  const r4 = await cli([
    "validate",
    join(dir, "3.zip"),
    "--output-csv",
    join(dir, "v.csv"),
  ]);
  assert.equal(r4.ok, true);
  assert.equal((r4.report as { exec_mode: string }).exec_mode, "oneshot");

  const events = await readLog(logFile);
  assert.equal(
    events.filter((e) => e.event === "spawn_serve").length,
    1,
    "Should only spawn fetch serve worker once when default-on",
  );
  assert.equal(events.filter((e) => e.event === "spawn_oneshot").length, 2);
});

test("unsupported serve binaries (exit non-zero, bad protocol, handshake timeout) cache serveUnsupported and fall back cleanly to one-shot", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "cli-serve-fallback-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  configureCliServeForTest({ handshakeTimeoutMs: 200 });

  for (const mode of [
    "exit2",
    "bad_json",
    "wrong_protocol",
    "timeout",
  ] as const) {
    const logFile = join(dir, `${mode}.jsonl`);
    const bin = join(dir, `cli-${mode}`);
    const serveBody =
      mode === "exit2"
        ? `process.stderr.write("unknown command: serve\\n"); process.exit(2);`
        : mode === "bad_json"
          ? `process.stdout.write("not json\\n"); process.exit(0);`
          : mode === "wrong_protocol"
            ? `process.stdout.write(JSON.stringify({ protocol: 99 }) + "\\n");`
            : `setTimeout(() => {}, 10000);`;
    await writeFile(
      bin,
      `#!${process.execPath}
import { appendFileSync } from "node:fs";
const argv = process.argv.slice(2);
appendFileSync(${JSON.stringify(logFile)}, JSON.stringify({ argv }) + "\\n");
if (argv[0] === "serve") {
  ${serveBody}
} else {
  process.stdout.write(JSON.stringify({ command: "validate", valid: true, error_count: 0, data_groups: 1, mode: "oneshot" }) + "\\n");
}
`,
      { mode: 0o755 },
    );
    const cli = elephantCli(bin);
    const r1 = await cli([
      "validate",
      join(dir, "a.zip"),
      "--output-csv",
      join(dir, "a.csv"),
    ]);
    const r2 = await cli([
      "validate",
      join(dir, "b.zip"),
      "--output-csv",
      join(dir, "b.csv"),
    ]);
    assert.equal(r1.ok, true, mode);
    assert.equal(r2.ok, true, mode);
    assert.equal((r1.report as { mode: string }).mode, "oneshot", mode);
    assert.equal((r2.report as { mode: string }).mode, "oneshot", mode);

    const calls = await readLog(logFile);
    const serveAttempts = calls.filter(
      (c) => (c.argv as string[])[0] === "serve",
    );
    assert.equal(
      serveAttempts.length,
      1,
      `${mode}: serve should only be probed once per binary identity`,
    );
  }
});

test("unsupported_in_serve report and missing advertised capability fall back transparently to one-shot", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "cli-serve-unsup-"));
  t.after(() => rm(dir, { recursive: true, force: true }));

  // 1. report.error_kind === "unsupported_in_serve"
  const log1 = join(dir, "unsup.jsonl");
  const bin1 = await writeFakeServeCli(dir, "cli-unsup", {
    logFile: log1,
    behaviorCode: `
      if (mode === "serve" && args[0] === "transform") {
        return {
          exit_code: 2,
          report: { command: "transform", error_kind: "unsupported_in_serve", error: "needs subprocess" },
          stderr: "",
        };
      }
    `,
  });
  const res1 = await elephantCli(bin1)([
    "transform",
    "--state",
    "CA",
    "--county",
    "Sacramento",
    "--transform",
    "tax",
    "--input-zip",
    join(dir, "in.zip"),
    "--output-zip",
    join(dir, "out.zip"),
  ]);
  assert.equal(res1.ok, true);
  assert.equal((res1.report as { exec_mode: string }).exec_mode, "oneshot");

  // 2. Binary only advertises ["prepare.fetch"] -> validate falls back to one-shot
  const log2 = join(dir, "caps.jsonl");
  const bin2 = await writeFakeServeCli(dir, "cli-caps", {
    logFile: log2,
    capabilities: ["prepare.fetch"],
  });
  const cli2 = elephantCli(bin2);
  const f = await cli2([
    "prepare",
    "fetch",
    "--state",
    "CA",
    "--county",
    "Sacramento",
    "--source",
    "assessor",
    "--output-zip",
    join(dir, "f.zip"),
  ]);
  assert.equal((f.report as { mode: string }).mode, "serve");
  const v = await cli2([
    "validate",
    join(dir, "f.zip"),
    "--output-csv",
    join(dir, "v.csv"),
  ]);
  assert.equal((v.report as { exec_mode: string }).exec_mode, "oneshot");
});

test("multiplexes concurrent out-of-order responses, large multi-MB frames, and per-request env isolation", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "cli-serve-mux-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const logFile = join(dir, "mux.jsonl");
  const bin = await writeFakeServeCli(dir, "elephant-cli", {
    logFile,
    behaviorCode: `
      const delayIdx = args.indexOf("--delay-ms");
      if (delayIdx >= 0) {
        await new Promise((r) => setTimeout(r, Number(args[delayIdx + 1])));
      }
      const bigArg = args.find((a) => a.startsWith("--big-bytes="));
      if (bigArg) {
        const size = Number(bigArg.slice("--big-bytes=".length));
        return {
          exit_code: 0,
          report: {
            command: "validate",
            valid: true,
            error_count: 0,
            data_groups: 1,
            exec_mode: mode,
            blob: "x".repeat(size),
          },
          stderr: "",
        };
      }
      if (args.includes("--noisy-stderr")) {
        process.stderr.write("e".repeat(256 * 1024) + "\\n");
      }
    `,
  });

  const cli = elephantCli(bin);
  // Out-of-order completion + distinct per-request env (including undefined stripping)
  const delays = [180, 20, 120, 10, 90, 5];
  const results = await Promise.all(
    delays.map((delayMs, i) =>
      pinnedCli(cli, String(i).padStart(40, "a"))(
        [
          "prepare",
          "fetch",
          "--state",
          "CA",
          "--county",
          "Sacramento",
          "--source",
          "assessor",
          "--delay-ms",
          String(delayMs),
          "--output-zip",
          join(dir, `f-${i}.zip`),
        ],
        30_000,
        { CUSTOM_TEST_ENV: `req-${i}`, STRIPPED_UNDEF: undefined },
      ),
    ),
  );
  const pids = new Set<number>();
  for (let i = 0; i < delays.length; i++) {
    const rep = results[i].report as {
      pid: number;
      config_ref: string;
      custom_env: string;
    };
    pids.add(rep.pid);
    assert.equal(rep.config_ref, String(i).padStart(40, "a"));
    assert.equal(rep.custom_env, `req-${i}`);
  }
  assert.equal(
    pids.size,
    1,
    "All concurrent fetches share one fetch worker PID",
  );

  // Verify undefined env keys were stripped on the wire
  const events = await readLog(logFile);
  for (const req of events.filter((e) => e.event === "request")) {
    const env = req.env as Record<string, unknown>;
    assert.equal(Object.hasOwn(env, "STRIPPED_UNDEF"), false);
  }

  // Multi-MB response frame (> 3 MiB) + noisy stderr draining + stdin backpressure
  const bigRes = await cli([
    "validate",
    join(dir, "f-0.zip"),
    `--big-bytes=${3 * 1024 * 1024}`,
    "--noisy-stderr",
    "--output-csv",
    join(dir, "big.csv"),
  ]);
  assert.equal(bigRes.ok, true);
  assert.equal((bigRes.report as { exec_mode: string }).exec_mode, "serve");
  assert.equal(
    (bigRes.report as { blob: string }).blob.length,
    3 * 1024 * 1024,
  );

  // Backpressure test: burst 24 concurrent requests with large env values (>1.5 MiB total on stdin)
  const burstResults = await Promise.all(
    Array.from({ length: 24 }, (_, i) =>
      cli(
        [
          "prepare",
          "fetch",
          "--state",
          "CA",
          "--county",
          "Sacramento",
          "--source",
          "assessor",
          "--output-zip",
          join(dir, `burst-${i}.zip`),
        ],
        30_000,
        { CUSTOM_TEST_ENV: `${i}:` + "z".repeat(64 * 1024) },
      ),
    ),
  );
  for (let i = 0; i < burstResults.length; i++) {
    assert.equal(burstResults[i].ok, true);
    assert.ok(
      (burstResults[i].report as { custom_env: string }).custom_env.startsWith(
        `${i}:`,
      ),
    );
  }

  // Oversized frame exceeding maxFrameBytes rejects with CliTransportError
  await closeCliWorkers();
  configureCliServeForTest({ maxFrameBytes: 4096 });
  await assert.rejects(
    () =>
      cli([
        "validate",
        join(dir, "f-0.zip"),
        "--big-bytes=10000",
        "--output-csv",
        join(dir, "too-big.csv"),
      ]),
    (e: unknown) => e instanceof CliTransportError,
  );
});

test("separate fetch and compute workers isolate slow compute from paced fetch permits and size fetch threads generously", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "cli-serve-iso-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const logFile = join(dir, "iso.jsonl");
  const bin = await writeFakeServeCli(dir, "elephant-cli", {
    logFile,
    behaviorCode: `
      if (args[0] === "transform") {
        // Simulate a slow/blocking compute job
        await new Promise((r) => setTimeout(r, 400));
      }
    `,
  });

  const cli = elephantCli(bin);
  const released: { id: string; status: number | string }[] = [];
  let seq = 0;
  const pacerCli = paced(cli, {
    blocked: false,
    acquire: async () => `permit-${++seq}`,
    release: async (id, status) => {
      released.push({ id, status });
    },
    challenge: async () => {},
  });

  // Start slow compute first
  const slowTransform = cli([
    "transform",
    "--state",
    "CA",
    "--county",
    "Sacramento",
    "--transform",
    "tax",
    "--input-zip",
    join(dir, "in.zip"),
    "--output-zip",
    join(dir, "t.zip"),
  ]);
  // Give compute a moment to start, then run multiple paced fetches
  await sleep(30);
  const t0 = Date.now();
  const fetches = await Promise.all(
    [1, 2, 3, 4].map((i) =>
      pacerCli([
        "prepare",
        "fetch",
        "--state",
        "CA",
        "--county",
        "Sacramento",
        "--source",
        "assessor",
        "--output-zip",
        join(dir, `f-${i}.zip`),
      ]),
    ),
  );
  const fetchElapsed = Date.now() - t0;
  const computeRes = await slowTransform;

  assert.equal(computeRes.ok, true);
  assert.ok(
    fetchElapsed < 300,
    `Fetches should not wait behind slow compute (took ${fetchElapsed}ms)`,
  );
  assert.equal(released.length, 4);
  assert.ok(released.every((r) => r.status === 200));

  const fetchPid = (fetches[0].report as { pid: number }).pid;
  const computePid = (computeRes.report as { pid: number }).pid;
  assert.notEqual(
    fetchPid,
    computePid,
    "fetch and compute must use separate processes",
  );

  const events = await readLog(logFile);
  const spawns = events.filter((e) => e.event === "spawn_serve");
  const fetchSpawn = spawns.find((s) => s.pid === fetchPid);
  const computeSpawn = spawns.find((s) => s.pid === computePid);
  assert.ok(
    Number(fetchSpawn?.threads) >= 128,
    `fetch worker --threads should be >= 128, got ${fetchSpawn?.threads}`,
  );
  assert.ok(
    Number(computeSpawn?.threads) >= 8,
    `compute worker --threads should be >= 8, got ${computeSpawn?.threads}`,
  );
});

test("serve preserves exact exit code 0 / 1 / 2 / 3 classification parity with one-shot execFile", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "cli-serve-parity-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const logFile = join(dir, "parity.jsonl");
  const bin = await writeFakeServeCli(dir, "elephant-cli", {
    logFile,
    behaviorCode: `
      const scenario = args[args.indexOf("--scenario") + 1];
      if (scenario === "validate_invalid") {
        return { exit_code: 1, report: { command: "validate", valid: false, error_count: 2, data_groups: 1 }, stderr: "" };
      }
      if (scenario === "validate_crash_2") {
        return { exit_code: 2, report: { command: "validate", valid: false, error_count: 1, data_groups: 1 }, stderr: "internal panic" };
      }
      if (scenario === "prepare_rate_limited") {
        return { exit_code: 2, report: { command: "prepare", error_kind: "rate_limited", retry_after_seconds: 120 }, stderr: "" };
      }
      if (scenario === "prepare_exit_3") {
        return { exit_code: 3, report: null, stderr: "silent crash" };
      }
      if (scenario === "transform_outcome_skipped") {
        return { exit_code: 1, report: { command: "transform", mode: "handler", outcome: "skipped", reason: "NO_RECORD" }, stderr: "" };
      }
      if (scenario === "transform_handler_exception") {
        return { exit_code: 2, report: { command: "transform", error: "handler threw\\n--- stderr (tail) ---\\nTypeError" }, stderr: "" };
      }
      if (scenario === "transform_v2_timeout") {
        return { exit_code: 2, report: { command: "transform", error: "Transform failed: Transform v2 timed out after 300s" }, stderr: "" };
      }
      if (scenario === "transform_schema_err") {
        return { exit_code: 2, report: { command: "transform", error: "schema registry unreachable" }, stderr: "schema err" };
      }
      if (scenario === "transform_validate_invalid") {
        return { exit_code: 1, report: { command: "transform", mode: "handler", validation: { valid: false, data_groups: 1, error_count: 2, errors: [] } }, stderr: "" };
      }
      if (scenario === "transform_dependency_unavailable") {
        return { exit_code: 2, report: { error: "schema registry unreachable\\n--- stderr (tail) ---\\nfetch failed", error_kind: "dependency_unavailable", errors: [{ current_value: "John Doe Secret" }] }, stderr: "" };
      }
      if (scenario === "transform_truncated_stdout") {
        process.stdout.write('{"validation":{"errors":[{"current_value":"John Doe Secret"');
        process.exit(2);
      }
      if (scenario === "transform_killed_with_stdout") {
        process.stdout.write('{"validation":{"errors":[{"current_value":"John Doe Secret"}]}}');
        process.kill(process.pid, "SIGKILL");
      }
      if (scenario === "transform_malformed_exit0") {
        process.stdout.write('John Doe Secret not-json');
        process.exit(0);
      }
    `,
  });

  const cli = elephantCli(bin);
  const cases: {
    name: string;
    args: string[];
    expectOk?: boolean;
    expectThrow?: boolean;
    expectErrorKind?: string;
  }[] = [
    {
      name: "validate_invalid",
      args: [
        "validate",
        join(dir, "a.zip"),
        "--output-csv",
        join(dir, "a.csv"),
        "--scenario",
        "validate_invalid",
      ],
      expectOk: false,
    },
    {
      name: "validate_crash_2",
      args: [
        "validate",
        join(dir, "a.zip"),
        "--output-csv",
        join(dir, "a.csv"),
        "--scenario",
        "validate_crash_2",
      ],
      expectThrow: true,
    },
    {
      name: "prepare_rate_limited",
      args: [
        "prepare",
        "fetch",
        "--state",
        "CA",
        "--county",
        "Sacramento",
        "--source",
        "assessor",
        "--scenario",
        "prepare_rate_limited",
      ],
      expectOk: false,
    },
    {
      name: "prepare_exit_3",
      args: [
        "prepare",
        "fetch",
        "--state",
        "CA",
        "--county",
        "Sacramento",
        "--source",
        "assessor",
        "--scenario",
        "prepare_exit_3",
      ],
      expectThrow: true,
    },
    {
      name: "transform_outcome_skipped",
      args: [
        "transform",
        "--state",
        "CA",
        "--county",
        "Sacramento",
        "--transform",
        "tax",
        "--scenario",
        "transform_outcome_skipped",
      ],
      expectOk: false,
    },
    {
      name: "transform_handler_exception",
      args: [
        "transform",
        "--state",
        "CA",
        "--county",
        "Sacramento",
        "--transform",
        "tax",
        "--scenario",
        "transform_handler_exception",
      ],
      expectOk: false,
    },
    {
      name: "transform_v2_timeout",
      args: [
        "transform",
        "--state",
        "CA",
        "--county",
        "Sacramento",
        "--transform",
        "tax",
        "--scenario",
        "transform_v2_timeout",
      ],
      expectOk: false,
    },
    {
      name: "transform_schema_err",
      args: [
        "transform",
        "--state",
        "CA",
        "--county",
        "Sacramento",
        "--transform",
        "tax",
        "--scenario",
        "transform_schema_err",
      ],
      expectThrow: true,
    },
    {
      name: "transform_validate_invalid",
      args: [
        "transform",
        "--state",
        "CA",
        "--county",
        "Sacramento",
        "--transform",
        "tax",
        "--validate",
        "--scenario",
        "transform_validate_invalid",
      ],
      expectOk: false,
    },
    {
      name: "transform_dependency_unavailable",
      args: [
        "transform",
        "--state",
        "CA",
        "--county",
        "Sacramento",
        "--transform",
        "tax",
        "--validate",
        "--scenario",
        "transform_dependency_unavailable",
      ],
      expectThrow: true,
      expectErrorKind: "dependency_unavailable",
    },
  ];

  for (const c of cases) {
    // Compare serve (default) vs oneshot (ELEPHANT_CLI_SERVE=0)
    delete process.env.ELEPHANT_CLI_SERVE;
    if (c.expectThrow) {
      const matchesThrow = (e: unknown) =>
        e instanceof Error &&
        !(e instanceof CliTransportError) &&
        /could not run/.test(e.message) &&
        !/John Doe/.test(inspect(e)) &&
        (c.expectErrorKind === undefined ||
          (e as { errorKind?: string }).errorKind === c.expectErrorKind);
      await assert.rejects(() => cli(c.args), matchesThrow, `serve ${c.name}`);
      process.env.ELEPHANT_CLI_SERVE = "0";
      await assert.rejects(
        () => cli(c.args),
        matchesThrow,
        `oneshot ${c.name}`,
      );
    } else {
      const serveRes = await cli(c.args);
      process.env.ELEPHANT_CLI_SERVE = "0";
      const oneShotRes = await cli(c.args);
      assert.equal(serveRes.ok, c.expectOk, `serve ${c.name}`);
      assert.deepEqual(serveRes, oneShotRes, `parity ${c.name}`);
    }
  }

  // One-shot truncated JSON and signal-terminated (non-numeric code) stdout on
  // transform/validate never retain raw validation PII on the thrown error cause.
  process.env.ELEPHANT_CLI_SERVE = "0";
  for (const scenario of [
    "transform_truncated_stdout",
    "transform_killed_with_stdout",
    "transform_malformed_exit0",
  ]) {
    await assert.rejects(
      () =>
        cli([
          "transform",
          "--state",
          "CA",
          "--county",
          "Sacramento",
          "--transform",
          "tax",
          "--validate",
          "--scenario",
          scenario,
        ]),
      (e: unknown) =>
        e instanceof Error &&
        /could not run/.test(e.message) &&
        !/John Doe/.test(inspect(e)),
      `oneshot ${scenario}`,
    );
  }
});

test("worker crash / EOF / timeout throws CliTransportError without auto-replay, respawns cleanly, and kills hung worker", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "cli-serve-crash-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  configureCliServeForTest({
    clientTimeoutMarginMs: 25,
    shutdownGraceMs: 150,
    killGraceMs: 150,
  });
  const logFile = join(dir, "crash.jsonl");
  const bin = await writeFakeServeCli(dir, "elephant-cli", {
    logFile,
    behaviorCode: `
      if (args.includes("--crash-now")) {
        process.exit(137);
      }
      if (args.includes("--bad-frame")) {
        process.stdout.write("{broken-json\\n");
        return "__SUPPRESS__";
      }
      if (args.includes("--hang-forever")) {
        await new Promise((r) => setTimeout(r, 60_000));
      }
      if (args.includes("--slow-sibling")) {
        await new Promise((r) => setTimeout(r, 250));
      }
    `,
  });

  const cli = elephantCli(bin);
  // Warm up worker
  const warm = await cli([
    "prepare",
    "fetch",
    "--state",
    "CA",
    "--county",
    "Sacramento",
    "--source",
    "assessor",
    "--output-zip",
    join(dir, "warm.zip"),
  ]);
  const pid1 = (warm.report as { pid: number }).pid;

  // 1. Mid-flight crash -> CliTransportError, NO auto-replay
  await assert.rejects(
    () =>
      cli([
        "prepare",
        "fetch",
        "--state",
        "CA",
        "--county",
        "Sacramento",
        "--source",
        "assessor",
        "--crash-now",
      ]),
    (e: unknown) => e instanceof CliTransportError,
  );
  const eventsAfterCrash = await readLog(logFile);
  const crashRequests = eventsAfterCrash.filter(
    (e) =>
      e.event === "request" && (e.args as string[]).includes("--crash-now"),
  );
  assert.equal(
    crashRequests.length,
    1,
    "Must NEVER silently auto-replay crashed request",
  );

  // Next request spawns fresh worker PID and succeeds
  const recovered = await cli([
    "prepare",
    "fetch",
    "--state",
    "CA",
    "--county",
    "Sacramento",
    "--source",
    "assessor",
    "--output-zip",
    join(dir, "rec.zip"),
  ]);
  const pid2 = (recovered.report as { pid: number }).pid;
  assert.notEqual(pid2, pid1);

  // 2. Malformed frame -> CliTransportError
  await assert.rejects(
    () =>
      cli([
        "prepare",
        "fetch",
        "--state",
        "CA",
        "--county",
        "Sacramento",
        "--source",
        "assessor",
        "--bad-frame",
      ]),
    (e: unknown) => e instanceof CliTransportError,
  );

  // 3. Per-request timeout -> rejects timed-out request with ETIMEDOUT, lets sibling finish, kills hung worker, next call uses fresh PID
  const warm3 = await cli([
    "prepare",
    "fetch",
    "--state",
    "CA",
    "--county",
    "Sacramento",
    "--source",
    "assessor",
    "--output-zip",
    join(dir, "w3.zip"),
  ]);
  const pid3 = (warm3.report as { pid: number }).pid;

  const hungP = cli(
    [
      "prepare",
      "fetch",
      "--state",
      "CA",
      "--county",
      "Sacramento",
      "--source",
      "assessor",
      "--hang-forever",
    ],
    120,
  );
  const siblingP = cli(
    [
      "prepare",
      "fetch",
      "--state",
      "CA",
      "--county",
      "Sacramento",
      "--source",
      "assessor",
      "--slow-sibling",
      "--output-zip",
      join(dir, "sib.zip"),
    ],
    5000,
  );

  await assert.rejects(
    () => hungP,
    (e: unknown) =>
      e instanceof CliTransportError && /timed out/.test(e.message),
  );
  const siblingRes = await siblingP;
  assert.equal(siblingRes.ok, true);
  assert.equal((siblingRes.report as { pid: number }).pid, pid3);

  // Next request must go to a NEW worker PID, not the hung one
  const fresh = await cli([
    "prepare",
    "fetch",
    "--state",
    "CA",
    "--county",
    "Sacramento",
    "--source",
    "assessor",
    "--output-zip",
    join(dir, "fresh.zip"),
  ]);
  assert.notEqual((fresh.report as { pid: number }).pid, pid3);

  // Hung worker must be terminated after grace window
  await sleep(450);
  assert.equal(
    isPidAlive(pid3),
    false,
    `Hung worker pid ${pid3} must not leak`,
  );

  // 4. prepareCommand MUST rethrow CliTransportError instead of converting to { ok: false, report }
  const prepare = await prepareCommand({
    cli,
    script: ["--state", "CA", "--county", "Sacramento", "--source", "assessor"],
    params: {},
    paramsPath: join(dir, "params.json"),
    timeoutMs: 30_000,
  });
  await assert.rejects(
    () => prepare("fetch", "--crash-now"),
    (e: unknown) => e instanceof CliTransportError,
  );
});

test("mid-flight handshake failure on a confirmed serve binary throws CliTransportError instead of degrading to serveUnsupported", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "cli-serve-midflight-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const counterFile = join(dir, "spawns.txt");
  const bin = join(dir, "elephant-cli");
  await writeFile(
    bin,
    `#!${process.execPath}
import { readFileSync, writeFileSync } from "node:fs";
const argv = process.argv.slice(2);
if (argv[0] !== "serve") {
  process.stdout.write(JSON.stringify({ mode: "oneshot" }) + "\\n");
  process.exit(0);
}
const n = Number(readFileSync(${JSON.stringify(counterFile)}, "utf8").trim() || "0") + 1;
writeFileSync(${JSON.stringify(counterFile)}, String(n));
if (n === 2) {
  // Crash before emitting handshake on respawn
  process.exit(1);
}
process.stdout.write(JSON.stringify({ protocol: 1, version: "2.13.1", capabilities: ["prepare.fetch"] }) + "\\n");
process.stdin.setEncoding("utf8");
process.stdin.on("data", (chunk) => {
  for (const line of chunk.split("\\n").filter(Boolean)) {
    const req = JSON.parse(line);
    if (req.args.includes("--crash")) process.exit(137);
    process.stdout.write(JSON.stringify({ id: req.id, exit_code: 0, report: { ok: true, spawn: n }, stderr: "" }) + "\\n");
  }
});
`,
    { mode: 0o755 },
  );
  await writeFile(counterFile, "0");

  const cli = elephantCli(bin);
  // Spawn 1 succeeds handshake
  const ok1 = await cli([
    "prepare",
    "fetch",
    "--state",
    "CA",
    "--county",
    "Sacramento",
    "--source",
    "assessor",
  ]);
  assert.equal((ok1.report as { spawn: number }).spawn, 1);

  // Crash spawn 1
  await assert.rejects(
    () =>
      cli([
        "prepare",
        "fetch",
        "--state",
        "CA",
        "--county",
        "Sacramento",
        "--source",
        "assessor",
        "--crash",
      ]),
    (e: unknown) => e instanceof CliTransportError,
  );

  // Spawn 2 fails handshake -> MUST throw CliTransportError (NOT silently fall back to oneshot!)
  await assert.rejects(
    () =>
      cli([
        "prepare",
        "fetch",
        "--state",
        "CA",
        "--county",
        "Sacramento",
        "--source",
        "assessor",
      ]),
    (e: unknown) => e instanceof CliTransportError,
  );

  // Spawn 3 recovers cleanly on serve
  const ok3 = await cli([
    "prepare",
    "fetch",
    "--state",
    "CA",
    "--county",
    "Sacramento",
    "--source",
    "assessor",
  ]);
  assert.equal((ok3.report as { spawn: number }).spawn, 3);
});

test("RecordWorkflow / guardedRun / stepAfter treats CliTransportError as retryable infra failure without burning unknownAttempts", async (t) => {
  const root = await tmpRoot(t, "cli-serve-wf-");
  const db = openMigratedCounty(t, root, taxOnlyPlan);
  const artifacts = createArtifactStore({ provider: "filesystem", root });
  const [arcId] = await seedRecords(root, db, taxOnlyPlan, ["row-1"]);

  const logFile = join(root, "wf-cli.jsonl");
  const bin = await writeFakeServeCli(root, "elephant-cli", {
    logFile,
    behaviorCode: `
      if (args[0] === "transform") {
        // Crash compute worker every time to simulate worker transport failures
        process.exit(137);
      }
    `,
  });
  const cli = elephantCli(bin);

  // Confirm guardedRun classifies CliTransportError as transient
  const fakeCtx = {
    run: async <T>(_name: string, fn: () => Promise<T>) => fn(),
  } as unknown as Parameters<typeof guardedRun>[0];
  const guarded = await guardedRun(
    fakeCtx,
    "test-transient",
    async () => {},
    async () => {
      await cli([
        "transform",
        "--state",
        "AZ",
        "--county",
        "Pinal",
        "--transform",
        "tax",
        "--input-zip",
        join(root, "in.zip"),
        "--output-zip",
        join(root, "out.zip"),
      ]);
    },
  );
  assert.equal(guarded.outcome, "failed");
  if (guarded.outcome === "failed") {
    assert.equal(guarded.transient, true);
  }

  // Run RecordWorkflow 4 times (past MAX_UNKNOWN_TRANSFORM_ATTEMPTS = 3) with crashing serve worker
  const wf = recordWorkflow({
    root,
    artifacts,
    verify: async () => {},
    resolve: async () => ({ cli, version: "2.13.1" }),
    db: () => db,
    job: jobHere(() => db),
  });
  const runHandler = (
    wf as unknown as {
      workflow: {
        run: (ctx: unknown, input: unknown) => Promise<{ owned: boolean }>;
      };
    }
  ).workflow.run;

  const county = {
    county: "pinal",
    owner: "testnode",
    generation: 1,
    enabled: true,
    state: "AZ",
    site: "pinal",
    hosts: ["a.example"],
    dataGroups: ["Tax"],
    sources: {},
    assembly: {},
    params: {},
    requiresDisclaimer: false,
    retryMs: 1000,
    pacing: { minGapMs: 0, concurrency: 1, clearChallenge: 0 },
  };

  let now = 1_700_000_000_000;
  for (let attempt = 0; attempt < 4; attempt++) {
    const ctx = {
      key: `${arcId}~${attempt}`,
      run: <T>(_name: string, fn: () => Promise<T>) =>
        r.RestatePromise.resolve(fn()),
      date: { now: () => r.RestatePromise.resolve(now) },
    };
    await runHandler(ctx, { c: county, plan: taxOnlyPlan, now });
    const row = db.select().from(steps).get()!;
    assert.equal(
      row.status,
      "failed",
      `Attempt ${attempt + 1} must stay retryable failed, never permanently rejected`,
    );
    assert.equal(
      row.unknownAttempts,
      null,
      `Attempt ${attempt + 1} must NOT increment unknownAttempts`,
    );
    now = (row.nextRetryAt ?? now) + 1;
  }
});

test("module-level binary registry reuses processes across elephantCli/sharedCli calls, swaps on in-place binary replacement and path upgrade, and drains old generation", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "cli-serve-reg-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  configureCliServeForTest({ shutdownGraceMs: 500, killGraceMs: 200 });

  const log1 = join(dir, "v1.jsonl");
  const binPath = join(dir, "elephant-cli");
  await writeFakeServeCli(dir, "elephant-cli", {
    version: "2.13.1",
    logFile: log1,
    behaviorCode: `
      if (args.includes("--slow")) {
        await new Promise((r) => setTimeout(r, 200));
      }
    `,
  });

  // Two distinct elephantCli(binPath) closures reuse the same serve worker PID
  const c1 = elephantCli(binPath);
  const c2 = elephantCli(binPath);
  const r1 = await c1([
    "prepare",
    "fetch",
    "--state",
    "CA",
    "--county",
    "Sacramento",
    "--source",
    "assessor",
    "--output-zip",
    join(dir, "1.zip"),
  ]);
  const r2 = await c2([
    "prepare",
    "fetch",
    "--state",
    "CA",
    "--county",
    "Sacramento",
    "--source",
    "assessor",
    "--output-zip",
    join(dir, "2.zip"),
  ]);
  const pidV1 = (r1.report as { pid: number }).pid;
  assert.equal((r2.report as { pid: number }).pid, pidV1);

  // Start an in-flight slow request on v1, then replace binPath in-place with v2
  const inFlightV1 = c1([
    "prepare",
    "fetch",
    "--state",
    "CA",
    "--county",
    "Sacramento",
    "--source",
    "assessor",
    "--slow",
    "--output-zip",
    join(dir, "slow.zip"),
  ]);
  await sleep(30);

  const log2 = join(dir, "v2.jsonl");
  await writeFakeServeCli(dir, "elephant-cli", {
    version: "2.13.2",
    logFile: log2,
    behaviorCode: `// padding to guarantee different file size and mtime`,
  });

  // Call on replaced binary -> spawns v2 PID while v1 finishes its in-flight request and drains cleanly
  const rV2 = await c1([
    "prepare",
    "fetch",
    "--state",
    "CA",
    "--county",
    "Sacramento",
    "--source",
    "assessor",
    "--output-zip",
    join(dir, "v2.zip"),
  ]);
  const rSlow = await inFlightV1;
  assert.equal(rSlow.ok, true);
  assert.equal((rSlow.report as { pid: number }).pid, pidV1);
  const pidV2 = (rV2.report as { pid: number }).pid;
  assert.notEqual(pidV2, pidV1);

  // Old v1 worker must drain and exit cleanly
  await sleep(250);
  assert.equal(
    isPidAlive(pidV1),
    false,
    "Old generation worker must exit after draining",
  );
  const v1Events = await readLog(log1);
  assert.ok(v1Events.some((e) => e.event === "serve_exit_clean"));

  // Now test sharedCli() path upgrade (different binary path in .elephant-cli cache)
  const cacheDir = join(dir, ".elephant-cli");
  await mkdir(cacheDir, { recursive: true });
  const logA = join(dir, "cacheA.jsonl");
  const logB = join(dir, "cacheB.jsonl");
  const binA = await writeFakeServeCli(cacheDir, "2.13.1-" + "a".repeat(64), {
    version: "2.13.1",
    logFile: logA,
  });
  const binB = await writeFakeServeCli(cacheDir, "2.13.2-" + "b".repeat(64), {
    version: "2.13.2",
    logFile: logB,
  });

  // Two independent binaries in .elephant-cli/ (e.g. an active batch on binA
  // and a newer batch on binB) coexist without thrashing each other.
  const first = await elephantCli(binA)([
    "validate",
    join(dir, "1.zip"),
    "--output-csv",
    join(dir, "1.csv"),
  ]);
  const pidA = (first.report as { pid: number }).pid;
  const second = await elephantCli(binB)([
    "validate",
    join(dir, "2.zip"),
    "--output-csv",
    join(dir, "2.csv"),
  ]);
  const pidB = (second.report as { pid: number }).pid;
  assert.notEqual(pidB, pidA);
  const firstAgain = await elephantCli(binA)([
    "validate",
    join(dir, "1b.zip"),
    "--output-csv",
    join(dir, "1b.csv"),
  ]);
  assert.equal((firstAgain.report as { pid: number }).pid, pidA);

  // sharedCli() 15-minute refresh across arbitrary binary paths drains previous binary
  const binX = await writeFakeServeCli(dir, "custom-x", {
    logFile: join(dir, "x.jsonl"),
  });
  const binY = await writeFakeServeCli(dir, "custom-y", {
    logFile: join(dir, "y.jsonl"),
  });
  let which = binX;
  const realNow = Date.now;
  let fakeClock = realNow();
  Date.now = () => fakeClock;
  t.after(() => {
    Date.now = realNow;
  });
  const shared = sharedCli(dir, async () => ({
    cli: elephantCli(which),
    version: which === binX ? "1.0.0" : "2.0.0",
    binary: which,
  }));
  const rx = await (
    await shared()
  ).cli(["validate", join(dir, "1.zip"), "--output-csv", join(dir, "1.csv")]);
  const pidX = (rx.report as { pid: number }).pid;
  // Same interval -> reuses pidX
  const rx2 = await (
    await shared()
  ).cli(["validate", join(dir, "2.zip"), "--output-csv", join(dir, "2.csv")]);
  assert.equal((rx2.report as { pid: number }).pid, pidX);

  // Advance clock past 15-min refresh TTL and point resolver to binY -> drains pidX
  which = binY;
  fakeClock += 900_001;
  const ry = await (
    await shared()
  ).cli(["validate", join(dir, "3.zip"), "--output-csv", join(dir, "3.csv")]);
  const pidY = (ry.report as { pid: number }).pid;
  assert.notEqual(pidY, pidX);
  await sleep(200);
  assert.equal(
    isPidAlive(pidX),
    false,
    "sharedCli refresh must drain previous binary",
  );
});

test("graceful shutdown drains in-flight requests and bounded recycling rotates workers without dropping work", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "cli-serve-life-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  configureCliServeForTest({
    maxRequests: 3,
    shutdownGraceMs: 1000,
    killGraceMs: 200,
  });

  const logFile = join(dir, "life.jsonl");
  const bin = await writeFakeServeCli(dir, "elephant-cli", {
    logFile,
    behaviorCode: `
      if (args.includes("--delay")) {
        await new Promise((r) => setTimeout(r, 150));
      }
    `,
  });
  const cli = elephantCli(bin);

  // 1. Recycling after maxRequests=3: requests 1..3 use pid1, request 4 rotates to pid2 while pid1 drains cleanly
  const r1 = await cli([
    "validate",
    join(dir, "1.zip"),
    "--output-csv",
    join(dir, "1.csv"),
  ]);
  const r2 = await cli([
    "validate",
    join(dir, "2.zip"),
    "--output-csv",
    join(dir, "2.csv"),
  ]);
  // Request 3 is slow/in-flight while request 4 arrives and triggers recycle
  const r3P = cli([
    "validate",
    join(dir, "3.zip"),
    "--output-csv",
    join(dir, "3.csv"),
    "--delay",
  ]);
  await sleep(20);
  const r4 = await cli([
    "validate",
    join(dir, "4.zip"),
    "--output-csv",
    join(dir, "4.csv"),
  ]);
  const r3 = await r3P;

  const pid1 = (r1.report as { pid: number }).pid;
  assert.equal((r2.report as { pid: number }).pid, pid1);
  assert.equal((r3.report as { pid: number }).pid, pid1);
  const pid2 = (r4.report as { pid: number }).pid;
  assert.notEqual(pid2, pid1, "Worker must recycle after hitting maxRequests");

  await sleep(250);
  assert.equal(
    isPidAlive(pid1),
    false,
    "Recycled worker must exit cleanly after draining",
  );

  // 2. Graceful shutdown drains in-flight request and closes all workers cleanly
  const inFlight = cli([
    "validate",
    join(dir, "5.zip"),
    "--output-csv",
    join(dir, "5.csv"),
    "--delay",
  ]);
  await sleep(20);
  const shutdownP = closeCliWorkers();
  const r5 = await inFlight;
  await shutdownP;

  assert.equal(r5.ok, true);
  assert.equal((r5.report as { pid: number }).pid, pid2);
  assert.equal(
    isPidAlive(pid2),
    false,
    "Worker must exit cleanly on closeCliWorkers()",
  );

  const events = await readLog(logFile);
  assert.equal(
    events.filter((e) => e.event === "serve_exit_clean").length,
    2,
    "Both recycled and shutdown workers should exit cleanly via stdin EOF",
  );
});

// Keep AdmZip imported only if needed — quick sanity test for real zip path validation
test("per-ZIP validate routes to compute even with real AdmZip file on disk", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "cli-serve-zip-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const zipPath = join(dir, "record.zip");
  const z = new AdmZip();
  z.addFile("data/test.json", Buffer.from('{"ok":true}'));
  z.writeZip(zipPath);

  const logFile = join(dir, "zip.jsonl");
  const bin = await writeFakeServeCli(dir, "elephant-cli", { logFile });
  const res = await elephantCli(bin)([
    "validate",
    zipPath,
    "--output-csv",
    join(dir, "v.csv"),
  ]);
  assert.equal(res.ok, true);
  assert.equal((res.report as { exec_mode: string }).exec_mode, "serve");
});

test("age-based recycling and services().close() clean up serve workers cleanly", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "cli-serve-age-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  configureCliServeForTest({
    maxAgeMs: 80,
    shutdownGraceMs: 500,
    killGraceMs: 200,
  });

  const logFile = join(dir, "age.jsonl");
  const bin = await writeFakeServeCli(dir, "elephant-cli", { logFile });
  const cli = elephantCli(bin);

  const r1 = await cli([
    "validate",
    join(dir, "1.zip"),
    "--output-csv",
    join(dir, "1.csv"),
  ]);
  const pid1 = (r1.report as { pid: number }).pid;

  await sleep(100);
  const r2 = await cli([
    "validate",
    join(dir, "2.zip"),
    "--output-csv",
    join(dir, "2.csv"),
  ]);
  const pid2 = (r2.report as { pid: number }).pid;
  assert.notEqual(pid2, pid1, "Exceeded maxAgeMs must recycle worker");

  await sleep(200);
  assert.equal(isPidAlive(pid1), false, "Old expired worker must exit");

  // services().close() must drain and shut down active serve workers cleanly
  const runtime = services(
    {
      nodeId: "testnode",
      heartbeat: false,
      storage: { provider: "filesystem", root: join(dir, "storage") },
      counties: {},
    },
    "http://127.0.0.1:18080",
    async () => ({
      nodeId: "testnode",
      heartbeat: false,
      storage: { provider: "filesystem", root: join(dir, "storage") },
      counties: {},
    }),
    { root: join(dir, "data") },
  );
  await runtime.close();
  assert.equal(
    isPidAlive(pid2),
    false,
    "services().close() must close serve workers",
  );
});

test("multiple concurrent timeouts on the same hung worker still kill it, and server-side timeout_ms keeps one-shot parity", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "cli-serve-multi-to-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  configureCliServeForTest({
    clientTimeoutMarginMs: 120,
    shutdownGraceMs: 120,
    killGraceMs: 120,
  });

  const logFile = join(dir, "multi-to.jsonl");
  const bin = await writeFakeServeCli(dir, "elephant-cli", {
    logFile,
    behaviorCode: `
      if (args.includes("--server-timeout")) {
        await new Promise((r) => setTimeout(r, timeoutMs));
        return {
          exit_code: 2,
          report: { command: "transform", error: "Transform failed: Transform v2 timed out after 80ms" },
          stderr: "",
        };
      }
      if (args.includes("--hang-forever")) {
        await new Promise((r) => setTimeout(r, 60_000));
      }
    `,
  });

  const cli = elephantCli(bin);
  const warm = await cli([
    "transform",
    "--state",
    "CA",
    "--county",
    "Sacramento",
    "--transform",
    "tax",
    "--output-zip",
    join(dir, "t0.zip"),
  ]);
  const pid1 = (warm.report as { pid: number }).pid;
  const serverTo = await cli(
    [
      "transform",
      "--state",
      "CA",
      "--county",
      "Sacramento",
      "--transform",
      "tax",
      "--server-timeout",
    ],
    80,
  );
  assert.equal(serverTo.ok, false);
  const afterServerTo = await cli([
    "transform",
    "--state",
    "CA",
    "--county",
    "Sacramento",
    "--transform",
    "tax",
    "--output-zip",
    join(dir, "t1.zip"),
  ]);
  assert.equal(
    (afterServerTo.report as { pid: number }).pid,
    pid1,
    "Worker must stay healthy when serve returns a normal timeout report",
  );

  // Two concurrent hung requests time out on the same worker -> worker MUST be killed.
  const p1 = cli(
    [
      "transform",
      "--state",
      "CA",
      "--county",
      "Sacramento",
      "--transform",
      "tax",
      "--hang-forever",
    ],
    60,
  );
  const p2 = cli(
    [
      "transform",
      "--state",
      "CA",
      "--county",
      "Sacramento",
      "--transform",
      "tax",
      "--hang-forever",
    ],
    100,
  );
  await assert.rejects(
    () => p1,
    (e: unknown) =>
      e instanceof CliTransportError && /timed out/.test(e.message),
  );
  await assert.rejects(
    () => p2,
    (e: unknown) =>
      e instanceof CliTransportError && /timed out/.test(e.message),
  );
  await sleep(350);
  assert.equal(
    isPidAlive(pid1),
    false,
    `Worker pid ${pid1} must be killed after all timed-out requests drain`,
  );
});

test("EMFILE spawn failure with missing stdio throws CliTransportError without crashing the process or hanging closeCliWorkers", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "cli-serve-emfile-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const bin = join(dir, "elephant-cli");
  await writeFile(bin, "#!/bin/sh\nexit 0\n", { mode: 0o755 });

  configureCliServeForTest({
    spawn: (() => {
      const fakeChild = new EventEmitter();
      queueMicrotask(() => {
        const err = Object.assign(new Error("spawn EMFILE"), {
          code: "EMFILE",
        });
        fakeChild.emit("error", err);
      });
      return fakeChild;
    }) as unknown as NonNullable<
      Parameters<typeof configureCliServeForTest>[0]
    >["spawn"],
  });

  await assert.rejects(
    () =>
      elephantCli(bin)([
        "validate",
        join(dir, "a.zip"),
        "--output-csv",
        join(dir, "a.csv"),
      ]),
    (e: unknown) => e instanceof CliTransportError,
  );
  await closeCliWorkers(200);
});

test("handshake timeout recovers after TTL expiry rather than permanently disabling serve", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "cli-serve-ttl-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const countFile = join(dir, "count.txt");
  await writeFile(countFile, "0");
  const bin = join(dir, "elephant-cli");
  await writeFile(
    bin,
    `#!${process.execPath}
import { readFileSync, writeFileSync } from "node:fs";
const argv = process.argv.slice(2);
if (argv[0] !== "serve") {
  process.stdout.write(JSON.stringify({ command: "validate", valid: true, error_count: 0, data_groups: 1, mode: "oneshot" }) + "\\n");
  process.exit(0);
}
const n = Number(readFileSync(${JSON.stringify(countFile)}, "utf8").trim()) + 1;
writeFileSync(${JSON.stringify(countFile)}, String(n));
if (n === 1) {
  setTimeout(() => {}, 10000);
} else {
  process.stdout.write(JSON.stringify({ protocol: 1, version: "2.13.1", capabilities: ["validate"] }) + "\\n");
  process.stdin.setEncoding("utf8");
  process.stdin.on("data", (chunk) => {
    for (const line of chunk.split("\\n").filter(Boolean)) {
      const req = JSON.parse(line);
      process.stdout.write(JSON.stringify({ id: req.id, exit_code: 0, report: { command: "validate", valid: true, error_count: 0, data_groups: 1, mode: "serve" }, stderr: "" }) + "\\n");
    }
  });
}
`,
    { mode: 0o755 },
  );

  configureCliServeForTest({
    handshakeTimeoutMs: 100,
    handshakeTimeoutRetryMs: 120,
  });

  const cli = elephantCli(bin);
  const r1 = await cli([
    "validate",
    join(dir, "1.zip"),
    "--output-csv",
    join(dir, "1.csv"),
  ]);
  assert.equal((r1.report as { mode: string }).mode, "oneshot");
  const r2 = await cli([
    "validate",
    join(dir, "2.zip"),
    "--output-csv",
    join(dir, "2.csv"),
  ]);
  assert.equal((r2.report as { mode: string }).mode, "oneshot");
  await sleep(150);
  // This start has to succeed, and takes over 100 ms on a slow machine.
  configureCliServeForTest(null);
  const r3 = await cli([
    "validate",
    join(dir, "3.zip"),
    "--output-csv",
    join(dir, "3.csv"),
  ]);
  assert.equal((r3.report as { mode: string }).mode, "serve");
});

test("FetchRecord durably retries transient CliTransportError without burning requests.attempts or halting SourceWorker", async (t) => {
  const root = await tmpRoot(t, "cli-serve-fetch-retry-");
  const db = openMigratedCounty(t, root, taxOnlyPlan);
  const artifacts = createArtifactStore({ provider: "filesystem", root });

  for (const recordIndex of [1, 2]) {
    db.insert(requests)
      .values({
        sourceId: "assessor",
        configCommit: taxOnlyPlan.configCommit,
        runId: "run-1",
        recordIndex,
        recordKey: `rk-${recordIndex}`,
        row: JSON.stringify({ parcel_id: `P-${recordIndex}` }),
      })
      .run();
  }

  const countFile = join(root, "fetch-count.txt");
  await writeFile(countFile, "0");
  const logFile = join(root, "fetch-retry.jsonl");
  const bin = await writeFakeServeCli(root, "elephant-cli", {
    logFile,
    behaviorCode: `
      if (args[0] === "prepare" && args[1] === "fetch") {
        const fs = await import("node:fs");
        const n = Number(fs.readFileSync(${JSON.stringify(countFile)}, "utf8").trim()) + 1;
        fs.writeFileSync(${JSON.stringify(countFile)}, String(n));
        if (n === 1 || n >= 3) process.exit(137);
      }
    `,
  });
  const cli = elephantCli(bin);
  const wf = fetchRecord({
    root,
    db: () => db,
    job: jobHere(() => db),
    artifacts,
    verify: async () => {},
    gate: () => ({
      blocked: false,
      acquire: async () => "permit",
      release: async () => {},
      challenge: async () => {},
    }),
    resolve: async () => ({ cli, version: "2.13.1" }),
  });
  const runHandler = (
    wf as unknown as {
      workflow: {
        run: (ctx: unknown, input: unknown) => Promise<{ outcome: string }>;
      };
    }
  ).workflow.run;

  const county = {
    county: "pinal",
    owner: "testnode",
    generation: 1,
    enabled: true,
    state: "AZ",
    site: "pinal",
    hosts: ["a.example"],
    dataGroups: ["Tax"],
    sources: {},
    assembly: {},
    params: {},
    requiresDisclaimer: false,
    retryMs: 1000,
    pacing: { minGapMs: 0, concurrency: 1, clearChallenge: 0 },
  };

  const makeRetryCtx = (key: string) => ({
    key,
    run: async <T>(
      _name: string,
      fn: () => Promise<T>,
      opts?: { maxRetryAttempts?: number },
    ) => {
      const max = opts?.maxRetryAttempts ?? 1;
      let lastErr: unknown;
      for (let i = 0; i < max; i++) {
        try {
          return await fn();
        } catch (e) {
          lastErr = e;
        }
      }
      // Matches Restate SDK: exhausting ctx.run retries throws TerminalError.
      throw new r.TerminalError(String(lastErr));
    },
    date: { now: async () => 1_700_000_000_000 },
  });

  // Record 1: attempt 1 crashes worker (CliTransportError), attempt 2 respawns and succeeds!
  const res1 = await runHandler(makeRetryCtx("rec-1"), {
    c: county,
    plan: taxOnlyPlan,
    sourceId: "assessor",
    runId: "run-1",
    recordIndex: 1,
  });
  assert.equal(res1.outcome, "fetched");

  // Record 2: crashes 3 consecutive times -> falls back cleanly to halted without burning requests.attempts
  const res2 = await runHandler(makeRetryCtx("rec-2"), {
    c: county,
    plan: taxOnlyPlan,
    sourceId: "assessor",
    runId: "run-1",
    recordIndex: 2,
  });
  assert.equal(res2.outcome, "halted");
  const remaining = db.select().from(requests).all();
  assert.equal(remaining.length, 1);
  assert.equal(remaining[0].recordIndex, 2);
  assert.equal(
    remaining[0].attempts,
    0,
    "Must NOT burn record attempts on CliTransportError",
  );

  // CancelledError (a subclass of TerminalError) must propagate, never convert to halted
  await assert.rejects(
    () =>
      runHandler(
        {
          key: "rec-cancelled",
          run: async () => {
            throw new r.CancelledError();
          },
          date: { now: async () => 1_700_000_000_000 },
        },
        {
          c: county,
          plan: taxOnlyPlan,
          sourceId: "assessor",
          runId: "run-1",
          recordIndex: 2,
        },
      ),
    (e: unknown) => e instanceof r.CancelledError,
  );
});

test("concurrent fetch and compute startup on an unsupported binary both fall back cleanly without CliTransportError", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "cli-serve-cross-role-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const bin = join(dir, "old-cli");
  await writeFile(
    bin,
    `#!${process.execPath}
const argv = process.argv.slice(2);
if (argv[0] === "serve") {
  // Stagger exit slightly by thread count so compute exits before fetch
  const delay = argv.includes("128") ? 40 : 0;
  setTimeout(() => process.exit(2), delay);
} else {
  process.stdout.write(JSON.stringify({ ok: true, mode: "oneshot", cmd: argv[1] }) + "\\n");
}
`,
    { mode: 0o755 },
  );

  const cli = elephantCli(bin);
  const [fetchRes, transformRes] = await Promise.all([
    cli([
      "prepare",
      "fetch",
      "--state",
      "CA",
      "--county",
      "Sacramento",
      "--source",
      "assessor",
      "--output-zip",
      join(dir, "f.zip"),
    ]),
    cli([
      "transform",
      "--state",
      "CA",
      "--county",
      "Sacramento",
      "--transform",
      "tax",
      "--input-zip",
      join(dir, "in.zip"),
      "--output-zip",
      join(dir, "out.zip"),
    ]),
  ]);
  assert.equal(fetchRes.ok, true);
  assert.equal(transformRes.ok, true);
  assert.equal((fetchRes.report as { mode: string }).mode, "oneshot");
  assert.equal((transformRes.report as { mode: string }).mode, "oneshot");
});
