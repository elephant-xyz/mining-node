import { test } from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer as createHttpServer } from "node:http";
import { connect as connectHttp2 } from "node:http2";
import { createServer as createNetServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as wait } from "node:timers/promises";
import { runtimePorts } from "../src/main.ts";

const appPath = join(import.meta.dirname, "..", "src", "app.ts");
const missingConfig = join(import.meta.dirname, "does-not-exist.yaml");
const restateBinary = process.env.RESTATE_SERVER;
const PRODUCTION_PORTS = new Set([15122, 18080, 19070, 19080]);

function baseEnv(
  overrides: Record<string, string | undefined>,
  configPath?: string,
) {
  const env: NodeJS.ProcessEnv = { ...process.env };
  if (configPath === undefined) delete env.MINING_CONFIG;
  else env.MINING_CONFIG = configPath;
  delete env.MINING_RESTATE_ADMIN_PORT;
  delete env.MINING_RESTATE_INGRESS_PORT;
  delete env.MINING_WORKER_PORT;
  delete env.HEARTBEAT_API_KEY;
  for (const [k, v] of Object.entries(overrides)) {
    if (v === undefined) delete env[k];
    else env[k] = v;
  }
  return env;
}

async function runAppExpectFailure(
  overrides: Record<string, string | undefined>,
) {
  const child = spawn(process.execPath, [appPath], {
    env: baseEnv(overrides, missingConfig),
    stdio: ["ignore", "pipe", "pipe"],
  });
  let stderr = "";
  child.stderr.setEncoding("utf8");
  child.stderr.on("data", (chunk) => {
    stderr += chunk;
  });
  const [code] = (await once(child, "exit")) as [number | null];
  return { code, stderr };
}

async function freeLoopbackPorts(count: number): Promise<number[]> {
  const sockets: ReturnType<typeof createNetServer>[] = [];
  const ports: number[] = [];
  try {
    while (ports.length < count) {
      const server = createNetServer();
      server.listen(0, "127.0.0.1");
      await once(server, "listening");
      const { port } = server.address() as AddressInfo;
      sockets.push(server);
      if (!PRODUCTION_PORTS.has(port) && !ports.includes(port)) {
        ports.push(port);
      }
    }
    return ports;
  } finally {
    await Promise.all(
      sockets.map(
        (s) => new Promise<void>((resolve) => s.close(() => resolve())),
      ),
    );
  }
}

async function waitForMessage(
  child: ReturnType<typeof spawn>,
  expected: unknown,
  timeoutMs = 15000,
) {
  let stderr = "";
  child.stderr?.setEncoding("utf8");
  child.stderr?.on("data", (chunk) => {
    stderr += chunk;
  });
  await new Promise<void>((resolve, reject) => {
    const timer = setTimeout(
      () =>
        reject(Error(`Timed out waiting for ${String(expected)}: ${stderr}`)),
      timeoutMs,
    );
    const onMessage = (msg: unknown) => {
      if (msg === expected) {
        cleanup();
        resolve();
      }
    };
    const onExit = (code: number | null, signal: NodeJS.Signals | null) => {
      cleanup();
      reject(
        Error(
          `Process exited (${code ?? signal}) before ${String(expected)}: ${stderr}`,
        ),
      );
    };
    const cleanup = () => {
      clearTimeout(timer);
      child.off("message", onMessage);
      child.off("exit", onExit);
    };
    child.on("message", onMessage);
    child.once("exit", onExit);
  });
}

test("src/app.ts fails early on partial port overrides before reading config", async () => {
  const partials: Record<string, string>[] = [
    { MINING_RESTATE_ADMIN_PORT: "29070" },
    { MINING_RESTATE_INGRESS_PORT: "28080" },
    { MINING_WORKER_PORT: "29080" },
    {
      MINING_RESTATE_ADMIN_PORT: "29070",
      MINING_RESTATE_INGRESS_PORT: "28080",
    },
    {
      MINING_RESTATE_ADMIN_PORT: "29070",
      MINING_WORKER_PORT: "29080",
    },
    {
      MINING_RESTATE_INGRESS_PORT: "28080",
      MINING_WORKER_PORT: "29080",
    },
  ];
  await Promise.all(
    partials.map(async (overrides) => {
      const { code, stderr } = await runAppExpectFailure(overrides);
      assert.notEqual(code, 0);
      assert.match(stderr, /MINING_RESTATE_ADMIN_PORT/);
      assert.match(stderr, /MINING_RESTATE_INGRESS_PORT/);
      assert.match(stderr, /MINING_WORKER_PORT/);
      assert.doesNotMatch(stderr, /ENOENT/);
    }),
  );
});

test("src/app.ts rejects non-canonical, out-of-range, empty, and host-qualified port overrides early", async () => {
  const invalidValues = [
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
    "29070.0",
    "1e4",
    "0x718e",
    "127.0.0.1:29070",
    "0.0.0.0:29070",
    "http://example.com:29070",
    "[::1]:29070",
  ];
  const names = [
    "MINING_RESTATE_ADMIN_PORT",
    "MINING_RESTATE_INGRESS_PORT",
    "MINING_WORKER_PORT",
  ] as const;
  await Promise.all(
    invalidValues.map(async (value, i) => {
      const badName = names[i % names.length];
      const overrides: Record<string, string> = {
        MINING_RESTATE_ADMIN_PORT: "29070",
        MINING_RESTATE_INGRESS_PORT: "28080",
        MINING_WORKER_PORT: "29080",
        [badName]: value,
      };
      const { code, stderr } = await runAppExpectFailure(overrides);
      assert.notEqual(code, 0, `${badName}=${JSON.stringify(value)}`);
      assert.match(stderr, new RegExp(badName));
      assert.doesNotMatch(stderr, /ENOENT/);
    }),
  );
});

test("src/app.ts rejects duplicate port overrides early", async () => {
  const duplicates: Record<string, string>[] = [
    {
      MINING_RESTATE_ADMIN_PORT: "29070",
      MINING_RESTATE_INGRESS_PORT: "29070",
      MINING_WORKER_PORT: "29080",
    },
    {
      MINING_RESTATE_ADMIN_PORT: "29070",
      MINING_RESTATE_INGRESS_PORT: "28080",
      MINING_WORKER_PORT: "29070",
    },
    {
      MINING_RESTATE_ADMIN_PORT: "29070",
      MINING_RESTATE_INGRESS_PORT: "28080",
      MINING_WORKER_PORT: "28080",
    },
    {
      MINING_RESTATE_ADMIN_PORT: "29070",
      MINING_RESTATE_INGRESS_PORT: "29070",
      MINING_WORKER_PORT: "29070",
    },
  ];
  await Promise.all(
    duplicates.map(async (overrides) => {
      const { code, stderr } = await runAppExpectFailure(overrides);
      assert.notEqual(code, 0);
      assert.match(stderr, /distinct/i);
      assert.doesNotMatch(stderr, /ENOENT/);
    }),
  );
});

test("runtimePorts preserves defaults when unset and binds overrides to loopback", async () => {
  assert.deepEqual(runtimePorts({}), {
    admin: "http://127.0.0.1:19070",
    ingress: "http://127.0.0.1:18080",
    port: 19080,
  });
  assert.deepEqual(
    runtimePorts({
      MINING_RESTATE_ADMIN_PORT: "1",
      MINING_RESTATE_INGRESS_PORT: "2",
      MINING_WORKER_PORT: "65535",
    }),
    {
      admin: "http://127.0.0.1:1",
      ingress: "http://127.0.0.1:2",
      port: 65535,
    },
  );
  // With all three env vars absent, src/app.ts passes port validation and
  // proceeds to config loading (missing config prevents touching default ports).
  const { code, stderr } = await runAppExpectFailure({});
  assert.notEqual(code, 0);
  assert.match(stderr, /ENOENT/);
});

test("src/app.ts wires overridden loopback admin, ingress, and worker ports end to end", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "miner-ports-stub-"));
  let workerPort = 0;
  let registeredUri = "";
  let workerReachableDuringRegister = false;
  let reconciledPath = "";

  const adminServer = createHttpServer(async (req, res) => {
    if (req.method === "GET" && req.url === "/deployments") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ deployments: [] }));
      return;
    }
    if (req.method === "POST" && req.url === "/deployments") {
      let raw = "";
      for await (const chunk of req) raw += chunk;
      registeredUri = (JSON.parse(raw) as { uri: string }).uri;
      const client = connectHttp2(`http://127.0.0.1:${workerPort}`);
      await once(client, "connect");
      workerReachableDuringRegister = true;
      client.close();
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ id: "dp_isolated" }));
      return;
    }
    res.writeHead(404).end();
  });
  adminServer.listen(0, "127.0.0.1");
  await once(adminServer, "listening");
  const adminPort = (adminServer.address() as AddressInfo).port;

  const ingressServer = createHttpServer((req, res) => {
    reconciledPath = req.url ?? "";
    res.writeHead(200, { "content-type": "application/json" });
    res.end("null");
  });
  ingressServer.listen(0, "127.0.0.1");
  await once(ingressServer, "listening");
  const ingressPort = (ingressServer.address() as AddressInfo).port;

  [workerPort] = await freeLoopbackPorts(1);

  const cfg = {
    nodeId: "isolated-stub-node",
    storage: { provider: "filesystem", root: join(root, "archive") },
    counties: {},
  };
  await writeFile(join(root, "config.yaml"), JSON.stringify(cfg));

  const child = spawn(process.execPath, [appPath], {
    cwd: root,
    env: baseEnv({
      MINING_RESTATE_ADMIN_PORT: String(adminPort),
      MINING_RESTATE_INGRESS_PORT: String(ingressPort),
      MINING_WORKER_PORT: String(workerPort),
    }),
    stdio: ["ignore", "pipe", "pipe", "ipc"],
  });

  t.after(async () => {
    if (child.exitCode === null) {
      const exit = once(child, "exit");
      child.kill("SIGTERM");
      await exit;
    }
    await Promise.all([
      new Promise<void>((resolve) => adminServer.close(() => resolve())),
      new Promise<void>((resolve) => ingressServer.close(() => resolve())),
    ]);
    await rm(root, { recursive: true, force: true });
  });

  await waitForMessage(child, "healthy");
  assert.equal(workerReachableDuringRegister, true);
  assert.equal(registeredUri, `http://127.0.0.1:${workerPort}/`);
  assert.equal(reconciledPath, "/HarvestFleet/isolated-stub-node/reconcile");

  const exit = once(child, "exit");
  child.kill("SIGTERM");
  const [code] = (await exit) as [number | null];
  assert.equal(code, 0);
});

test(
  "src/app.ts runs with isolated Restate server and empty counties without touching production ports",
  { skip: !restateBinary, timeout: 60000 },
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), "miner-ports-restate-"));
    const [ingressPort, adminPort, bindPort, workerPort] =
      await freeLoopbackPorts(4);
    const admin = `http://127.0.0.1:${adminPort}`;
    const ingress = `http://127.0.0.1:${ingressPort}`;
    const toml = (await readFile("deploy/restate.toml", "utf8"))
      .replace("15122", String(bindPort))
      .replace("18080", String(ingressPort))
      .replace("19070", String(adminPort));
    await writeFile(join(root, "server.toml"), toml);
    await writeFile(
      join(root, "config.yaml"),
      JSON.stringify({
        nodeId: "isolated-restate-node",
        storage: { provider: "filesystem", root: join(root, "archive") },
        counties: {},
      }),
    );

    const server = spawn(
      restateBinary!,
      ["-c", "server.toml", "--no-logo", "--log-filter", "error"],
      { cwd: root, stdio: "inherit" },
    );
    let child: ReturnType<typeof spawn> | undefined;
    t.after(async () => {
      if (child && child.exitCode === null) {
        const exit = once(child, "exit");
        child.kill("SIGTERM");
        await exit;
      }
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

    child = spawn(process.execPath, [appPath], {
      cwd: root,
      env: baseEnv({
        MINING_RESTATE_ADMIN_PORT: String(adminPort),
        MINING_RESTATE_INGRESS_PORT: String(ingressPort),
        MINING_WORKER_PORT: String(workerPort),
      }),
      stdio: ["ignore", "pipe", "pipe", "ipc"],
    });

    await waitForMessage(child, "healthy", 30000);

    const deployments = (await (
      await fetch(admin + "/deployments")
    ).json()) as { deployments: { uri: string }[] };
    assert.deepEqual(
      deployments.deployments.map((d) => d.uri),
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
    const [code] = (await exit) as [number | null];
    assert.equal(code, 0);
  },
);
