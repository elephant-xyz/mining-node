import assert from "node:assert/strict";
import { chmod, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import test from "node:test";
import {
  closeOneShotCli,
  configureOneShotCliForTest,
  elephantCli,
} from "../src/mortgage-publish.ts";
import { services } from "../src/services.ts";
import { readConfig } from "../src/config.ts";

type GroupPids = { childPid: number; grandchildPid: number };

function isAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (e) {
    return (e as NodeJS.ErrnoException).code === "EPERM";
  }
}

async function readPids(path: string, timeoutMs = 5000): Promise<GroupPids> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const content = (await readFile(path, "utf8")).trim();
      if (content) return JSON.parse(content) as GroupPids;
    } catch {}
    await sleep(20);
  }
  throw new Error(`Timed out waiting for ${path}`);
}

async function assertGroupDead(
  { childPid, grandchildPid }: GroupPids,
  timeoutMs = 3000,
): Promise<void> {
  for (const [label, pid] of [
    ["child", childPid],
    ["grandchild", grandchildPid],
  ] as const) {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline && isAlive(pid)) await sleep(20);
    assert.equal(isAlive(pid), false, `${label} ${pid} should be terminated`);
  }
}

async function writeFakeCli(
  dir: string,
  name: string,
  body: string,
): Promise<string> {
  const scriptPath = join(dir, name);
  const implPath = join(dir, `.${name}.mjs`);
  await writeFile(implPath, `${body}\n`, "utf8");
  await writeFile(
    scriptPath,
    `#!/bin/sh\nexec ${JSON.stringify(process.execPath)} ${JSON.stringify(implPath)} "$@"\n`,
    "utf8",
  );
  await chmod(scriptPath, 0o755);
  return scriptPath;
}

const hangWithGrandchild = (pidsFile: string) => `
import { spawn } from "node:child_process";
import { writeFileSync } from "node:fs";

const ignoreTerm = process.argv.includes("--ignore-term");
const grandchild = spawn(
  "/bin/sh",
  ["-c", ignoreTerm ? "trap '' TERM; exec sleep 30" : "exec sleep 30"],
  { stdio: "ignore" },
);
if (ignoreTerm) process.on("SIGTERM", () => {});
writeFileSync(
  ${JSON.stringify(pidsFile)},
  JSON.stringify({ childPid: process.pid, grandchildPid: grandchild.pid }),
);
setInterval(() => {}, 1000);
`;

test("one-shot elephantCli timeout kills both child and grandchild processes (including SIGTERM-ignoring grandchildren)", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "one-shot-cli-timeout-"));
  t.after(async () => {
    configureOneShotCliForTest(null);
    await rm(dir, { recursive: true, force: true });
  });
  configureOneShotCliForTest({ killGraceMs: 150 });

  const pidsFile = join(dir, "pids.json");
  const bin = await writeFakeCli(dir, "fake-cli", hangWithGrandchild(pidsFile));

  for (const extraArgs of [[], ["--ignore-term"]]) {
    await rm(pidsFile, { force: true });
    const runPromise = elephantCli(bin)(["hash", ...extraArgs], 600);
    runPromise.catch(() => {});
    const pids = await readPids(pidsFile);
    assert.ok(isAlive(pids.childPid), "child should be alive before timeout");
    assert.ok(
      isAlive(pids.grandchildPid),
      "grandchild should be alive before timeout",
    );

    await assert.rejects(runPromise, /elephant-cli hash could not run/);
    await assertGroupDead(pids);
  }
});

test("closeOneShotCli and services.close terminate in-flight one-shot child and grandchild process groups", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "one-shot-cli-close-"));
  t.after(async () => {
    configureOneShotCliForTest(null);
    await closeOneShotCli();
    await rm(dir, { recursive: true, force: true });
  });
  configureOneShotCliForTest({ killGraceMs: 150 });

  const pidsFile = join(dir, "pids.json");
  const bin = await writeFakeCli(dir, "fake-cli", hangWithGrandchild(pidsFile));

  // 1. Direct closeOneShotCli() terminates SIGTERM-ignoring child + grandchild.
  const run1 = elephantCli(bin)(["hash", "--ignore-term"], 60_000);
  run1.catch(() => {});
  const p1 = await readPids(pidsFile);
  assert.ok(isAlive(p1.childPid));
  assert.ok(isAlive(p1.grandchildPid));

  await closeOneShotCli();
  await assert.rejects(run1, /elephant-cli hash could not run/);
  await assertGroupDead(p1);

  // 2. services().close() also terminates in-flight one-shot CLI processes.
  await rm(pidsFile, { force: true });
  const cfg = readConfig(
    JSON.stringify({
      nodeId: "shutdown-test",
      storage: { provider: "filesystem", root: join(dir, "archive") },
      counties: {},
    }),
  );
  const svc = services(cfg, "http://127.0.0.1:1", async () => cfg, {
    root: join(dir, "work"),
  });

  const run2 = elephantCli(bin)(["hash"], 60_000);
  run2.catch(() => {});
  const p2 = await readPids(pidsFile);
  assert.ok(isAlive(p2.childPid));
  assert.ok(isAlive(p2.grandchildPid));

  await svc.close();
  await assert.rejects(run2, /elephant-cli hash could not run/);
  await assertGroupDead(p2);
});

test("one-shot elephantCli preserves stdout JSON, classified failures, error.code, and maxBuffer overflow cleanup", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "one-shot-cli-parity-"));
  t.after(async () => {
    configureOneShotCliForTest(null);
    await closeOneShotCli();
    await rm(dir, { recursive: true, force: true });
  });

  const pidsFile = join(dir, "overflow-pids.json");
  const bin = await writeFakeCli(
    dir,
    "fake-cli",
    `
import { spawn } from "node:child_process";
import { writeFileSync } from "node:fs";

const mode = process.argv[process.argv.indexOf("--mode") + 1];
if (mode === "ok") {
  process.stdout.write(JSON.stringify({ command: "hash", ok: true }));
  process.exit(0);
}
if (mode === "exit1") {
  process.stdout.write(JSON.stringify({ command: "validate", valid: false, error_count: 1 }));
  process.exit(1);
}
if (mode === "handler_err") {
  process.stdout.write(JSON.stringify({
    command: "transform",
    error: "Transform failed\\n--- stderr (tail) ---\\nReferenceError: bad",
  }));
  process.exit(2);
}
if (mode === "unclassified_exit2") {
  process.stderr.write("fatal setup error");
  process.exit(2);
}
if (mode === "overflow_stdout") {
  const grandchild = spawn("/bin/sh", ["-c", "exec sleep 30"], { stdio: "ignore" });
  writeFileSync(${JSON.stringify(pidsFile)}, JSON.stringify({ childPid: process.pid, grandchildPid: grandchild.pid }));
  process.stdout.write("x".repeat(4096));
  setInterval(() => {}, 1000);
}
`,
  );

  const cli = elephantCli(bin);

  assert.deepEqual(await cli(["hash", "--mode", "ok"]), {
    ok: true,
    report: { command: "hash", ok: true },
  });
  assert.deepEqual(await cli(["validate", "--mode", "exit1"]), {
    ok: false,
    report: { command: "validate", valid: false, error_count: 1 },
  });
  assert.deepEqual(
    await cli([
      "transform",
      "--transform",
      "mortgage",
      "--mode",
      "handler_err",
    ]),
    {
      ok: false,
      report: {
        command: "transform",
        error: "Transform failed\n--- stderr (tail) ---\nReferenceError: bad",
      },
    },
  );
  await assert.rejects(
    cli(["hash", "--mode", "unclassified_exit2"]),
    (err: unknown) =>
      err instanceof Error &&
      /elephant-cli hash could not run: fatal setup error/.test(err.message) &&
      (err as NodeJS.ErrnoException).code === undefined,
  );
  await assert.rejects(
    elephantCli(join(dir, "does-not-exist"))(["hash"]),
    (err: unknown) =>
      err instanceof Error &&
      /elephant-cli hash could not run/.test(err.message) &&
      (err as NodeJS.ErrnoException).code === "ENOENT",
  );

  configureOneShotCliForTest({ maxBufferBytes: 1024, killGraceMs: 150 });
  await assert.rejects(
    cli(["hash", "--mode", "overflow_stdout"], 10_000),
    (err: unknown) =>
      err instanceof Error &&
      /elephant-cli hash could not run/.test(err.message) &&
      (err as NodeJS.ErrnoException).code ===
        "ERR_CHILD_PROCESS_STDIO_MAXBUFFER",
  );
  await assertGroupDead(await readPids(pidsFile));
});

test("one-shot transform passes --timeout-ms and gives outer watchdog clientTimeoutMarginMs before process-group kill", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "one-shot-cli-transform-timeout-"));
  t.after(async () => {
    configureOneShotCliForTest(null);
    await closeOneShotCli();
    await rm(dir, { recursive: true, force: true });
  });
  configureOneShotCliForTest({
    clientTimeoutMarginMs: 600,
    killGraceMs: 150,
  });

  const pidsFile = join(dir, "hang-pids.json");
  const bin = await writeFakeCli(
    dir,
    "fake-cli",
    `
import { spawn } from "node:child_process";
import { writeFileSync } from "node:fs";

const argv = process.argv.slice(2);
const mode = argv[argv.indexOf("--mode") + 1];
if (mode === "echo") {
  process.stdout.write(JSON.stringify({ command: "transform", argv }));
  process.exit(0);
}
if (mode === "internal_timeout") {
  setTimeout(() => {
    process.stdout.write(JSON.stringify({
      command: "transform",
      argv,
      error: "Transform failed: Transform v2 timed out after 150ms",
    }));
    process.exit(2);
  }, 240);
} else if (mode === "hang") {
  const grandchild = spawn("/bin/sh", ["-c", "exec sleep 30"], { stdio: "ignore" });
  writeFileSync(${JSON.stringify(pidsFile)}, JSON.stringify({ childPid: process.pid, grandchildPid: grandchild.pid }));
  setInterval(() => {}, 1000);
}
`,
  );

  const cli = elephantCli(bin);

  const echoed = await cli(
    ["transform", "--transform", "mortgage", "--mode", "echo"],
    150.2,
  );
  assert.equal(echoed.ok, true);
  const echoedArgv = (echoed.report as { argv: string[] }).argv;
  const idx = echoedArgv.indexOf("--timeout-ms");
  assert.ok(idx >= 0, `expected --timeout-ms in ${JSON.stringify(echoedArgv)}`);
  assert.equal(echoedArgv[idx + 1], "151");

  const timed = await cli(
    ["transform", "--transform", "mortgage", "--mode", "internal_timeout"],
    150,
  );
  assert.equal(timed.ok, false);
  assert.match(
    String((timed.report as { error: string }).error),
    /Transform v2 timed out/,
  );

  const started = Date.now();
  const hangRun = cli(
    ["transform", "--transform", "mortgage", "--mode", "hang"],
    150,
  );
  hangRun.catch(() => {});
  const hangPids = await readPids(pidsFile);
  await assert.rejects(hangRun, /elephant-cli transform could not run/);
  assert.ok(
    Date.now() - started >= 650,
    "outer watchdog should wait for timeoutMs + clientTimeoutMarginMs",
  );
  await assertGroupDead(hangPids);
});

test("one-shot transform transparently falls back when an older elephant-cli rejects --timeout-ms", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "one-shot-cli-timeout-fallback-"));
  t.after(async () => {
    configureOneShotCliForTest(null);
    await closeOneShotCli();
    await rm(dir, { recursive: true, force: true });
  });
  configureOneShotCliForTest({
    clientTimeoutMarginMs: 500,
    killGraceMs: 150,
  });

  const logFile = join(dir, "invocations.jsonl");
  const pidsFile = join(dir, "hang-pids.json");

  const bin = await writeFakeCli(
    dir,
    "fake-cli",
    `
import { spawn } from "node:child_process";
import { appendFileSync, writeFileSync } from "node:fs";

const argv = process.argv.slice(2);
appendFileSync(${JSON.stringify(logFile)}, JSON.stringify(argv) + "\\n");
if (argv.includes("--timeout-ms")) {
  process.stderr.write("error: unexpected argument '--timeout-ms' found\\n");
  process.exit(2);
}
if (argv.includes("--hang")) {
  const grandchild = spawn("/bin/sh", ["-c", "exec sleep 30"], { stdio: "ignore" });
  writeFileSync(${JSON.stringify(pidsFile)}, JSON.stringify({ childPid: process.pid, grandchildPid: grandchild.pid }));
  setInterval(() => {}, 1000);
} else {
  process.stdout.write(JSON.stringify({ command: "transform", version: "2.15.2", argv }));
  process.exit(0);
}
`,
  );

  const cli = elephantCli(bin);

  const first = await cli(["transform", "--transform", "mortgage"], 150);
  assert.equal(first.ok, true);
  assert.equal((first.report as { version: string }).version, "2.15.2");
  const logAfterFirst = (await readFile(logFile, "utf8"))
    .trim()
    .split("\n")
    .map((line) => JSON.parse(line) as string[]);
  assert.equal(logAfterFirst.length, 2);
  assert.ok(logAfterFirst[0].includes("--timeout-ms"));
  assert.ok(!logAfterFirst[1].includes("--timeout-ms"));

  const second = await cli(["transform", "--transform", "mortgage"], 150);
  assert.equal(second.ok, true);
  const logAfterSecond = (await readFile(logFile, "utf8"))
    .trim()
    .split("\n")
    .map((line) => JSON.parse(line) as string[]);
  assert.equal(logAfterSecond.length, 3);
  assert.ok(!logAfterSecond[2].includes("--timeout-ms"));

  const started = Date.now();
  const hangRun = cli(["transform", "--transform", "mortgage", "--hang"], 150);
  hangRun.catch(() => {});
  const hangPids = await readPids(pidsFile);
  await assert.rejects(hangRun, /elephant-cli transform could not run/);
  assert.ok(Date.now() - started >= 550);
  await assertGroupDead(hangPids);
});
