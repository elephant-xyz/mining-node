import assert from "node:assert/strict";
import { fork, spawnSync } from "node:child_process";
import { once } from "node:events";
import { existsSync } from "node:fs";
import {
  chmod,
  mkdir,
  mkdtemp,
  readdir,
  readFile,
  readlink,
  rm,
  symlink,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { test, type TestContext } from "node:test";
import { setTimeout as wait } from "node:timers/promises";
import { startRestate } from "./shared-input-harness.ts";

/** An installed miner, in a home whose name the shell must not read. */
async function installed(t: TestContext) {
  const home = await mkdtemp(join(tmpdir(), "o'brien $HOME "));
  t.after(async () => {
    await chmod(join(home, "tools"), 0o700); // A test may have locked it.
    await rm(home, { recursive: true, force: true });
  });
  const root = join(home, ".local/share/elephant-miner");
  const tools = join(home, "tools");
  await mkdir(join(root, "releases/old/src"), { recursive: true });
  await mkdir(tools);
  await symlink(process.execPath, join(tools, "node"));
  await symlink(resolve("."), join(root, "releases/new"));
  await writeFile(join(root, "releases/current"), "new");
  const ports: NodeJS.ProcessEnv = {};
  const run = (file: string, args: string[], env: NodeJS.ProcessEnv) => {
    const { status, stdout, stderr } = spawnSync(file, args, {
      cwd: "/",
      env: { HOME: home, ...env },
      encoding: "utf8",
    });
    return { status, stdout, stderr };
  };
  return {
    home,
    root,
    tools,
    launcher: join(root, "bin/elephant-miner"),
    use: (release: string) =>
      writeFile(join(root, "releases/current"), release),
    /** As the installer does. */
    install: (PATH = tools, at = root) =>
      run(process.execPath, [resolve("src/launcher.ts"), at], { PATH }).stdout,
    /** As an operator does, from a shell that has no node. */
    type: (path: string, ...args: string[]) =>
      run(path, args, { ...ports, PATH: "/usr/bin:/bin", INIT_CWD: "/" }),
    ports,
  };
}

test("elephant-miner runs the current release from any folder, without node on PATH", async (t) => {
  const miner = await installed(t);
  assert.match(miner.install(), /elephant-miner status/);
  const command = join(miner.tools, "elephant-miner");
  for (const args of [[], ["nope"]]) {
    const { status, stderr } = miner.type(command, ...args);
    assert.equal(status, 2);
    assert.match(stderr, /^Usage: elephant-miner/);
  }

  await miner.use("old");
  const { status, stderr } = miner.type(command, "status");
  assert.equal(status, 1);
  assert.match(stderr, /release old has no commands/);
});

test("the command goes to ~/.local/bin when the folder of node is read-only", async (t) => {
  const miner = await installed(t);
  await chmod(miner.tools, 0o500);
  const own = join(miner.home, ".local/bin");
  assert.ok(miner.install().includes(`add ${own} to PATH`));
  assert.ok(!miner.install(`${miner.tools}:${own}`).includes("to PATH"));
  assert.equal(miner.type(join(own, "elephant-miner")).status, 2);
});

test("the command goes to ~/.local/bin when the installation has its own node", async (t) => {
  const miner = await installed(t);
  const bin = join(miner.root, "node/bin");
  await mkdir(bin, { recursive: true });
  await symlink(process.execPath, join(bin, "node"));
  const own = join(miner.home, ".local/bin");
  assert.ok(miner.install(bin).includes(`add ${own} to PATH`));
  assert.deepEqual(await readdir(bin), ["node"]);
  assert.equal(miner.type(join(own, "elephant-miner")).status, 2);
});

test("a taken name is left alone and reported", async (t) => {
  const miner = await installed(t);
  const name = join(miner.tools, "elephant-miner");
  await writeFile(name, "a tool of the operator");
  const said = miner.install();
  assert.ok(said.includes(`${name} is something else`));
  assert.ok(said.includes(`Use ${miner.launcher} instead`));
  assert.equal(await readFile(name, "utf8"), "a tool of the operator");
  assert.equal(miner.type(miner.launcher).status, 2);

  // Not even a link to nowhere is replaced, nor a file in the node's folder.
  await rm(name);
  await symlink("/nowhere", name);
  assert.ok(miner.install().includes(`${name} is something else`));
  assert.equal(await readlink(name), "/nowhere");
  await writeFile(miner.launcher, "mine");
  assert.ok(miner.install().includes(`${miner.launcher} is something else`));
  assert.equal(await readFile(miner.launcher, "utf8"), "mine");
});

test("a node that moved gets a new launcher, and one with its own root no link", async (t) => {
  const miner = await installed(t);
  miner.install();
  const moved = join(miner.home, "moved");
  await mkdir(moved);
  await symlink(process.execPath, join(moved, "node"));
  await rm(join(miner.tools, "node"));
  assert.notEqual(miner.type(miner.launcher).status, 2);
  miner.install(moved);
  assert.equal(miner.type(miner.launcher).status, 2);

  await rm(join(moved, "elephant-miner"));
  const other = join(miner.home, "trial");
  const said = miner.install(moved, other);
  assert.ok(said.includes(`${other}/bin/elephant-miner status`));
  assert.deepEqual(await readdir(moved), ["node"]);
});

const binary = process.env.RESTATE_SERVER;
test(
  "an installed node moves to county files once its update is accepted, and puts the command in place",
  { skip: !binary, timeout: 90_000 },
  async (t) => {
    const miner = await installed(t);
    const { port } = await startRestate(t, binary!, miner.root);
    Object.assign(miner.ports, {
      MINING_RESTATE_INGRESS_PORT: String(port),
      MINING_RESTATE_ADMIN_PORT: String(port + 1),
      MINING_WORKER_PORT: String(port + 3),
    });
    await writeFile(
      join(miner.root, "config.yaml"),
      `{ nodeId: studio, platform: false, storage: { provider: filesystem, root: ${JSON.stringify(miner.root)} }, counties: {} }`,
    );
    const applied = join(miner.root, "config.applied.json");
    /** Runs the node as launchd does, or as the supervisor does. */
    const startNode = (script = "deploy/supervisor.js") => {
      const node = fork(resolve(script), [], {
        cwd: miner.root,
        env: {
          ...miner.ports,
          HOME: miner.home,
          PATH: miner.tools + ":/usr/bin:/bin",
          MINING_RELEASES: join(miner.root, "releases"),
          RESTATE_LOGGING: "ERROR",
        },
        silent: true,
      });
      let log = "";
      for (const stream of [node.stdout!, node.stderr!])
        stream.on("data", (text) => (log += text));
      const exit = once(node, "exit");
      const stop = async () => {
        node.kill();
        await exit;
      };
      t.after(stop);
      return { stop, log: () => log, message: once(node, "message") };
    };

    // An update the supervisor has not accepted yet can still be rolled back,
    // to a release that knows only config.yaml.
    const pending = join(miner.root, "releases/pending");
    await writeFile(pending, "new");
    const trial = startNode("src/app.ts");
    assert.equal((await trial.message)[0], "healthy");
    await wait(500);
    assert.ok(!existsSync(applied));
    await trial.stop();

    const command = join(miner.tools, "elephant-miner");
    await rm(command);
    await writeFile(command, "a tool of the operator");
    await miner.use("old");
    const first = startNode();
    while (!existsSync(applied)) await wait(20);
    assert.ok(!existsSync(pending));
    while (!first.log().includes("The elephant-miner command")) await wait(20);
    assert.ok(first.log().includes(`${command} is something else`));
    await first.stop();

    await rm(command);
    await rm(applied);
    const second = startNode();
    while (!existsSync(applied)) await wait(20);
    while (!existsSync(command)) await wait(20);
    const { status, stdout } = miner.type(command, "status");
    assert.deepEqual([status, stdout], [0, "config.yaml: applied\n"]);
    await second.stop();

    // Restate is up, but must not keep the command for some other day.
    for (const args of [["stop", "pinal"], ["apply"], ["status"]]) {
      const began = Date.now();
      const { status, stderr } = miner.type(command, ...args);
      assert.equal(status, 1);
      assert.match(stderr, /The node is not running/);
      assert.ok(Date.now() - began < 5000);
    }
  },
);
