import { test } from "node:test";
import assert from "node:assert/strict";
import { fork, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

const quickExit = pathToFileURL(
  join(import.meta.dirname, "..", "src", "quick-exit.ts"),
).href;
// What a hung exit looks like: the listeners have run, and the main thread waits
// in native code for good.
const hang = `process.reallyExit = () => {
  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0);
};`;

test("a process ends after its exit listeners, also when Node's own exit hangs", async (t) => {
  const run = async (end: string) => {
    const child = spawn(
      process.execPath,
      [
        "--input-type=module",
        "-e",
        `import { quickExit } from ${JSON.stringify(quickExit)};
import { writeSync } from "node:fs";
${hang}
process.on("exit", () => writeSync(1, "listener\\n"));
${end}`,
      ],
      { stdio: ["ignore", "pipe", "inherit"] },
    );
    t.after(() => child.kill("SIGKILL"));
    let out = "";
    child.stdout.on("data", (chunk) => (out += chunk));
    const ended = once(child, "close").then(() => true);
    await once(child.stdout, "data");
    const timeout = new Promise<false>((done) =>
      setTimeout(done, 2000, false).unref(),
    );
    return { out, ended: await Promise.race([ended, timeout]) };
  };
  assert.deepEqual(await run("process.exit(0);"), {
    out: "listener\n",
    ended: false,
  });
  assert.deepEqual(await run("quickExit();"), {
    out: "listener\n",
    ended: true,
  });
});

test("the supervisor starts the next version when the old one's exit hangs", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "quick-exit-"));
  const release = async (version: string, app: string) => {
    await mkdir(join(root, version, "src"), { recursive: true });
    await writeFile(join(root, version, "src/app.ts"), app);
  };
  await writeFile(join(root, "current"), "0.1.0");
  await release(
    "0.1.0",
    `import { quickExit } from ${JSON.stringify(quickExit)};
${hang}
process.once("SIGTERM", () => quickExit());
setInterval(() => {}, 1000);
process.send("healthy");
process.send({ upgrade: "0.1.1" });`,
  );
  await release(
    "0.1.1",
    `setInterval(() => {}, 1000);
process.send("healthy", () => console.log("started"));`,
  );
  const child = fork(
    join(import.meta.dirname, "..", "deploy", "supervisor.js"),
    [],
    {
      env: { MINING_RELEASES: root },
      stdio: ["ignore", "pipe", "inherit", "ipc"],
    },
  );
  t.after(async () => {
    const exited = once(child, "exit");
    child.kill("SIGTERM");
    await exited;
    await rm(root, { recursive: true, force: true });
  });
  await once(child.stdout!, "data", { signal: AbortSignal.timeout(20000) });
  while ((await readFile(join(root, "current"), "utf8")) !== "0.1.1")
    await new Promise((done) => setTimeout(done, 50));
  await assert.rejects(readFile(join(root, "rejected")), { code: "ENOENT" });
});
