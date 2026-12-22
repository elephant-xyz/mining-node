import { test } from "node:test";
import assert from "node:assert/strict";
import { fork, spawn, spawnSync } from "node:child_process";
import { once } from "node:events";
import { setTimeout as wait } from "node:timers/promises";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { runtimePorts } from "../src/main.ts";
import { freePorts } from "./free-ports.ts";

const appPath = join(import.meta.dirname, "..", "src", "app.ts");
const supervisorPath = join(
  import.meta.dirname,
  "..",
  "deploy",
  "supervisor.js",
);
const missingConfig = join(import.meta.dirname, "does-not-exist.yaml");
const restateBinary = process.env.RESTATE_SERVER;
const NAMES = [
  "MINING_RESTATE_ADMIN_PORT",
  "MINING_RESTATE_INGRESS_PORT",
  "MINING_WORKER_PORT",
] as const;

const ports = (a?: string, i?: string, w?: string): NodeJS.ProcessEnv => ({
  ...(a !== undefined && { MINING_RESTATE_ADMIN_PORT: a }),
  ...(i !== undefined && { MINING_RESTATE_INGRESS_PORT: i }),
  ...(w !== undefined && { MINING_WORKER_PORT: w }),
});

test("runtimePorts validates defaults, loopback overrides, partials, syntax, and distinctness", () => {
  assert.deepEqual(runtimePorts({}), {
    admin: "http://127.0.0.1:19070",
    ingress: "http://127.0.0.1:18080",
    port: 19080,
  });
  assert.deepEqual(runtimePorts(ports("1", "2", "65535")), {
    admin: "http://127.0.0.1:1",
    ingress: "http://127.0.0.1:2",
    port: 65535,
  });

  for (const mask of [1, 2, 3, 4, 5, 6]) {
    const env = ports(
      mask & 1 ? "29070" : undefined,
      mask & 2 ? "28080" : undefined,
      mask & 4 ? "29080" : undefined,
    );
    assert.throws(
      () => runtimePorts(env),
      /MINING_RESTATE_ADMIN_PORT.*MINING_RESTATE_INGRESS_PORT.*MINING_WORKER_PORT/,
    );
  }

  const invalid = [
    "",
    "0",
    "65536",
    "99999",
    "100000",
    "-1",
    "+29070",
    "029070",
    " 29070",
    "29070 ",
    "29070\n",
    "29070.0",
    "1e4",
    "0x718e",
    "127.0.0.1:29070",
    "0.0.0.0:29070",
    "http://example.com:29070",
    "[::1]:29070",
  ];
  for (const name of NAMES)
    for (const value of invalid)
      assert.throws(
        () =>
          runtimePorts({ ...ports("29070", "28080", "29080"), [name]: value }),
        new RegExp(name),
        `${name}=${JSON.stringify(value)}`,
      );

  for (const [a, i, w] of [
    ["29070", "29070", "29080"],
    ["29070", "28080", "29070"],
    ["29070", "28080", "28080"],
    ["29070", "29070", "29070"],
  ])
    assert.throws(() => runtimePorts(ports(a, i, w)), /distinct/i);
});

test("src/app.ts fails port validation before reading config and falls through when unset", () => {
  const partial = spawnSync(process.execPath, [appPath], {
    env: { MINING_CONFIG: missingConfig, MINING_WORKER_PORT: "29080" },
    encoding: "utf8",
  });
  assert.notEqual(partial.status, 0);
  assert.match(partial.stderr, /MINING_RESTATE_ADMIN_PORT/);
  assert.doesNotMatch(partial.stderr, /ENOENT/);

  const unset = spawnSync(process.execPath, [appPath], {
    env: { MINING_CONFIG: missingConfig },
    encoding: "utf8",
  });
  assert.notEqual(unset.status, 0);
  assert.match(unset.stderr, /ENOENT/);
});

test("src/app.ts defaults UV_THREADPOOL_SIZE to 32 when omitted and honors an explicit override", () => {
  const probe = (extra: Record<string, string>) => {
    const out = spawnSync(
      process.execPath,
      [
        "--input-type=module",
        "-e",
        `import(${JSON.stringify(appPath)}).catch(() => {});
process.on("exit", () => console.log("UV=" + process.env.UV_THREADPOOL_SIZE));`,
      ],
      {
        env: { MINING_CONFIG: missingConfig, ...extra },
        encoding: "utf8",
      },
    );
    return out.stdout.trim();
  };
  assert.equal(probe({}), "UV=32");
  assert.equal(probe({ UV_THREADPOOL_SIZE: "" }), "UV=32");
  assert.equal(probe({ UV_THREADPOOL_SIZE: "8" }), "UV=8");
});

test("deploy/supervisor.js defaults UV_THREADPOOL_SIZE to 32 and honors an explicit override", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "supervisor-uv-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const releaseDir = join(root, "0.1.0", "src");
  await mkdir(releaseDir, { recursive: true });
  await writeFile(join(root, "current"), "0.1.0");
  await writeFile(
    join(releaseDir, "app.ts"),
    `process.send?.("healthy"); console.log("UV=" + process.env.UV_THREADPOOL_SIZE); setInterval(() => {}, 1000);\n`,
  );

  const run = async (extra: Record<string, string>) => {
    const child = fork(supervisorPath, [], {
      env: { MINING_RELEASES: root, ...extra },
      stdio: ["ignore", "pipe", "pipe", "ipc"],
    });
    const line = await new Promise<string>((resolve, reject) => {
      let stdout = "";
      child.stdout?.on("data", (chunk) => {
        stdout += String(chunk);
        if (stdout.includes("\n")) resolve(stdout.trim());
      });
      child.once("exit", (code) =>
        reject(new Error(`supervisor exited early (${code}): ${stdout}`)),
      );
    });
    const exited = once(child, "exit");
    child.kill("SIGTERM");
    const [code] = await exited;
    assert.equal(code, 0);
    return line;
  };

  assert.equal(await run({}), "UV=32");
  assert.equal(await run({ UV_THREADPOOL_SIZE: "" }), "UV=32");
  assert.equal(await run({ UV_THREADPOOL_SIZE: "12" }), "UV=12");
});

test(
  "src/app.ts runs with isolated Restate server and empty counties without touching production ports",
  { skip: !restateBinary, timeout: 60000 },
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), "miner-ports-restate-"));
    const port = await freePorts();
    const ingress = "http://127.0.0.1:" + port;
    const admin = "http://127.0.0.1:" + (port + 1);
    const toml = (await readFile("deploy/restate.toml", "utf8"))
      .replace("15122", String(port + 2))
      .replace("18080", String(port))
      .replace("19070", String(port + 1));
    await writeFile(join(root, "server.toml"), toml);
    const server = spawn(
      restateBinary!,
      ["-c", "server.toml", "--no-logo", "--log-filter", "error"],
      { cwd: root, stdio: "inherit" },
    );
    t.after(async () => {
      if (server.exitCode === null) {
        const exit = once(server, "exit");
        server.kill();
        await exit;
      }
      await rm(root, { recursive: true, force: true });
    });
    let ready = false;
    for (let i = 0; i < 150; i++) {
      if (
        await fetch(admin + "/health")
          .then((res) => res.ok)
          .catch(() => false)
      ) {
        ready = true;
        break;
      }
      await wait(100);
    }
    assert.ok(ready, "isolated restate-server did not become healthy");

    const workerPort = port + 3;
    await writeFile(
      join(root, "config.yaml"),
      JSON.stringify({
        nodeId: "isolated-restate-node",
        storage: { provider: "filesystem", root: join(root, "archive") },
        counties: {},
      }),
    );

    const child = spawn(process.execPath, [appPath], {
      cwd: root,
      env: ports(String(port + 1), String(port), String(workerPort)),
      stdio: ["ignore", "inherit", "inherit", "ipc"],
    });
    t.after(async () => {
      if (child.exitCode === null) {
        const exit = once(child, "exit");
        child.kill("SIGTERM");
        await exit;
      }
    });

    const [msg] = await once(child, "message", {
      signal: AbortSignal.timeout(30000),
    });
    assert.equal(msg, "healthy");

    const { deployments } = (await (
      await fetch(admin + "/deployments")
    ).json()) as { deployments: { uri: string }[] };
    assert.deepEqual(
      deployments.map((d) => d.uri),
      [`http://127.0.0.1:${workerPort}/`],
    );

    const statusRes = await fetch(
      ingress + "/HarvestFleet/isolated-restate-node/status",
      { method: "POST" },
    );
    assert.ok(statusRes.ok);
    const status = (await statusRes.json()) as {
      counties?: Record<string, string>;
      error?: string;
    };
    assert.deepEqual(status.counties, {});
    assert.equal(status.error, undefined);

    const exit = once(child, "exit");
    child.kill("SIGTERM");
    assert.equal(((await exit) as [number | null])[0], 0);
  },
);
