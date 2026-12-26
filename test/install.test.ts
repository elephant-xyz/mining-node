import { test, type TestContext } from "node:test";
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtemp, mkdir, readFile, writeFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

test(
  "macOS first install writes both launch jobs with the complete argument lists and refuses to replace them",
  { skip: process.platform !== "darwin" },
  async (t) => {
    const home = await mkdtemp(join(tmpdir(), "install-"));
    t.after(() => rm(home, { recursive: true, force: true }));
    const root = join(home, ".local/share/elephant-miner");
    await mkdir(join(root, "bin"), { recursive: true });
    await mkdir(join(root, "releases/test/src"), { recursive: true });
    await writeFile(join(root, "bin/restate-server"), "", { mode: 0o700 });
    await writeFile(join(root, "releases/current"), "test");
    await writeFile(join(root, "releases/test/src/app.ts"), "");
    for (const name of ["curl", "launchctl", "node", "ipfs"])
      await writeFile(join(home, name), "#!/bin/bash\nexit 0\n", {
        mode: 0o700,
      });
    const run = () =>
      execFileSync("/bin/bash", ["deploy/install-macos.sh"], {
        env: { PATH: home + ":/usr/bin:/bin", HOME: home },
        stdio: "pipe",
      });
    run();
    const args = (unit: string) =>
      JSON.parse(
        execFileSync(
          "/usr/bin/plutil",
          [
            "-extract",
            "ProgramArguments",
            "json",
            "-o",
            "-",
            join(
              home,
              "Library/LaunchAgents/xyz.elephant.miner." + unit + ".plist",
            ),
          ],
          { encoding: "utf8" },
        ),
      );
    assert.deepEqual(args("node"), [
      join(home, "node"),
      join(root, "bin/supervisor.mjs"),
    ]);
    assert.deepEqual(args("restate"), [
      join(root, "bin/restate-server"),
      "-c",
      join(root, "server.toml"),
      "--no-logo",
      "--log-filter",
      "warn",
    ]);
    assert.deepEqual(args("ipfs"), [
      join(home, "ipfs"),
      "daemon",
      "--migrate=true",
    ]);
    const env = (unit: string) =>
      JSON.parse(
        execFileSync(
          "/usr/bin/plutil",
          [
            "-extract",
            "EnvironmentVariables",
            "json",
            "-o",
            "-",
            join(
              home,
              "Library/LaunchAgents/xyz.elephant.miner." + unit + ".plist",
            ),
          ],
          { encoding: "utf8" },
        ),
      );
    assert.equal(env("ipfs").IPFS_PATH, join(root, "ipfs"));
    assert.equal(env("node").IPFS_API, "http://127.0.0.1:5001");
    assert.throws(run);
  },
);

test(
  "with the GitHub CLI, the node starts through a script that hands it the CLI's login",
  { skip: process.platform !== "darwin" },
  async (t) => {
    const home = await mkdtemp(join(tmpdir(), "install-gh-"));
    t.after(() => rm(home, { recursive: true, force: true }));
    const root = join(home, ".local/share/elephant-miner");
    await mkdir(join(root, "bin"), { recursive: true });
    await mkdir(join(root, "releases/test/src"), { recursive: true });
    await writeFile(join(root, "bin/restate-server"), "", { mode: 0o700 });
    await writeFile(join(root, "releases/current"), "test");
    await writeFile(join(root, "releases/test/src/app.ts"), "");
    for (const name of ["curl", "launchctl", "ipfs"])
      await writeFile(join(home, name), "#!/bin/bash\nexit 0\n", {
        mode: 0o700,
      });
    // The fake node prints the token it was started with.
    await writeFile(
      join(home, "node"),
      '#!/bin/bash\necho "token=$ATLAS_GITHUB_TOKEN"\n',
      { mode: 0o700 },
    );
    await writeFile(
      join(home, "gh"),
      '#!/bin/bash\n[ "$*" = "auth token --hostname github.com" ] && echo gho_test\n',
      { mode: 0o700 },
    );
    const env = { PATH: home + ":/usr/bin:/bin", HOME: home };
    execFileSync("/bin/bash", ["deploy/install-macos.sh"], {
      env,
      stdio: "pipe",
    });
    const start = join(root, "bin/start-node.sh");
    assert.deepEqual(
      JSON.parse(
        execFileSync(
          "/usr/bin/plutil",
          [
            "-extract",
            "ProgramArguments",
            "json",
            "-o",
            "-",
            join(home, "Library/LaunchAgents/xyz.elephant.miner.node.plist"),
          ],
          { encoding: "utf8" },
        ),
      ),
      ["/bin/bash", start],
    );
    const run = (extra = {}) =>
      execFileSync("/bin/bash", [start], {
        env: { ...env, ...extra },
        encoding: "utf8",
      }).trim();
    assert.equal(run(), "token=gho_test");
    // A token set in the agent's environment wins over the CLI login.
    assert.equal(run({ ATLAS_GITHUB_TOKEN: "set" }), "token=set");
  },
);

test("the one-line installer trusts the same release key as the node", async () => {
  const installer = await readFile("deploy/install.sh", "utf8");
  const updates = await readFile("src/updates.ts", "utf8");
  const key = (text: string) =>
    text.match(
      /-----BEGIN PUBLIC KEY-----\n(\S+)\n-----END PUBLIC KEY-----/,
    )?.[1];
  assert.ok(key(installer));
  assert.equal(key(installer), key(updates));
  execFileSync("/bin/bash", ["-n", "deploy/install.sh"]);
});

test(
  "the one-line installer names the node by itself, the same on every run",
  { skip: process.platform !== "darwin" },
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), "install-name-"));
    t.after(() => rm(root, { recursive: true, force: true }));
    const config = async (nodeId = "") => {
      await rm(join(root, "config.yaml"), { force: true });
      execFileSync(
        "/bin/bash",
        [
          "-c",
          // Every function of the installer, without running it.
          'eval "$(sed "$ d" deploy/install.sh)"; root="$1"; write_config',
          "-",
          root,
        ],
        {
          env: { PATH: "/usr/sbin:/usr/bin:/bin", ELEPHANT_NODE_ID: nodeId },
          stdio: "pipe",
        },
      );
      return execFileSync(
        "/usr/bin/awk",
        ["/^nodeId:/ {print $2}", join(root, "config.yaml")],
        {
          encoding: "utf8",
        },
      ).trim();
    };
    const name = await config();
    assert.match(name, /^[a-z0-9][a-z0-9-]{0,56}-[0-9a-f]{6}$/);
    assert.equal(await config(), name);
    assert.equal(await config("office-mac-1"), "office-mac-1");
    await assert.rejects(config("Bad Name"));
  },
);

/** Runs one function of the one-line installer on its own. */
const installer = (home: string, call: string) =>
  execFileSync(
    "/bin/bash",
    [
      "-c",
      'eval "$(sed "$ d" deploy/install.sh)"; root="$HOME/.local/share/elephant-miner"; tmp="$HOME/tmp"; ' +
        call,
    ],
    {
      env: { PATH: home + ":/usr/sbin:/usr/bin:/bin", HOME: home },
      encoding: "utf8",
      stdio: "pipe",
    },
  );

/** A home with a `curl` that serves a Node.js which prints `v26.15.1`. */
async function homeWithNode(t: TestContext) {
  const home = await mkdtemp(join(tmpdir(), "install-node-"));
  t.after(() => rm(home, { recursive: true, force: true }));
  const root = join(home, ".local/share/elephant-miner");
  for (const dir of [
    "tmp",
    "dist/node/bin",
    "Library/LaunchAgents",
    ".local/share/elephant-miner/bin",
  ])
    await mkdir(join(home, dir), { recursive: true });
  const version = (await readFile("deploy/install.sh", "utf8")).match(
    /^NODE_VERSION=(.+)$/m,
  )?.[1];
  const script = (text: string) => ({ text: "#!/bin/bash\n" + text + "\n" });
  const executable = (path: string, { text }: { text: string }) =>
    writeFile(path, text, { mode: 0o700 });
  await executable(
    join(home, "dist/node/bin/node"),
    script(`echo v${version}`),
  );
  execFileSync("/usr/bin/tar", [
    "-czf",
    join(home, "node.tar.gz"),
    "-C",
    join(home, "dist"),
    "node",
  ]);
  // `curl -fsSL -o <file> <url>`
  await executable(
    join(home, "curl"),
    script('echo "$4" >>"$HOME/fetched"; cp "$HOME/node.tar.gz" "$3"'),
  );
  // The pinned digests are those of the real downloads.
  await executable(join(home, "shasum"), script("cat >/dev/null"));
  const fetched = () => readFile(join(home, "fetched"), "utf8").catch(() => "");
  return { home, root, version, executable, script, fetched };
}

test(
  "the one-line installer runs the node on the official Node.js, after checking its digest",
  { skip: process.platform !== "darwin" },
  async (t) => {
    const { home, root, version, fetched } = await homeWithNode(t);
    const run = () =>
      installer(home, "install_node; command -v node; node --version")
        .trim()
        .split("\n")
        .slice(-2);
    const expected = [join(root, "node/bin/node"), "v" + version];
    assert.deepEqual(run(), expected);
    assert.match(
      await fetched(),
      /^https:\/\/nodejs\.org\/dist\/v[\d.]+\/node-v[\d.]+-darwin-(arm64|x64)\.tar\.gz\n$/,
    );
    assert.deepEqual(run(), expected);
    assert.equal((await fetched()).split("\n").length, 2, "only one download");

    await rm(join(home, "shasum")); // The real one: the digest is another.
    await writeFile(join(root, "node/bin/node"), "#!/bin/bash\necho v24.1.0\n");
    assert.throws(run, /does not match its checksum/);
    assert.match(
      await readFile(join(root, "node/bin/node"), "utf8"),
      /v24\.1\.0/,
      "the one there stays",
    );
  },
);

for (const start of ["directly", "through the start script"])
  test(
    `the one-line installer moves an installed node that starts ${start} to the official Node.js`,
    { skip: process.platform !== "darwin" },
    async (t) => {
      const { home, root, version, executable, script, fetched } =
        await homeWithNode(t);
      const old = join(home, "homebrew/node");
      const supervisor = join(root, "bin/supervisor.mjs");
      const startNode = join(root, "bin/start-node.sh");
      const plist = join(
        home,
        "Library/LaunchAgents/xyz.elephant.miner.node.plist",
      );
      const agent = {
        Label: "xyz.elephant.miner.node",
        ProgramArguments:
          start === "directly" ? [old, supervisor] : ["/bin/bash", startNode],
        EnvironmentVariables: {
          PATH: join(home, "homebrew") + ":/usr/bin:/bin",
          FILEBASE_TOKEN: "secret",
        },
        KeepAlive: true,
      };
      execFileSync("/usr/bin/plutil", ["-convert", "xml1", "-o", plist, "-"], {
        input: JSON.stringify(agent),
      });
      const text = `#!/bin/bash\n# As installed\nexec "${old}" "${supervisor}"\n`;
      await writeFile(startNode, text, { mode: 0o700 });
      await mkdir(join(home, "homebrew"));
      const read = async () => ({
        agent: JSON.parse(
          execFileSync(
            "/usr/bin/plutil",
            ["-convert", "json", "-o", "-", plist],
            {
              encoding: "utf8",
            },
          ),
        ),
        text: await readFile(startNode, "utf8"),
      });

      // One without the shared locks stays, wherever it is.
      await executable(old, script("exit 1"));
      assert.equal(installer(home, "switch_node"), "");
      assert.deepEqual(await read(), { agent, text });
      assert.equal(await fetched(), "");

      await executable(old, script("exit 0"));
      const said = installer(home, "switch_node");
      // The new one has none of these locks either.
      await executable(
        join(root, "node/bin/node"),
        script(`[ "$1" = --version ] && echo v${version}`),
      );
      const node = join(root, "node/bin/node");
      const through = start !== "directly";
      assert.deepEqual(await read(), {
        agent: {
          ...agent,
          ProgramArguments: through
            ? agent.ProgramArguments
            : [node, supervisor],
          EnvironmentVariables: {
            ...agent.EnvironmentVariables,
            PATH: `${join(root, "node/bin")}:${agent.EnvironmentVariables.PATH}`,
          },
        },
        text: through ? text.replace(old, node) : text,
      });
      assert.match(
        said,
        /launchctl bootout gui\/\d+\/xyz\.elephant\.miner\.node/,
      );
      const after = await read();
      assert.equal(installer(home, "switch_node"), "");
      assert.deepEqual(await read(), after);
    },
  );

test(
  "the one-line installer leaves a node alone that starts in a way of its own",
  { skip: process.platform !== "darwin" },
  async (t) => {
    const { home, executable, script, fetched } = await homeWithNode(t);
    const plist = join(
      home,
      "Library/LaunchAgents/xyz.elephant.miner.node.plist",
    );
    const own = join(home, "own.sh");
    await executable(own, script('touch "$HOME/started"'));
    for (const ProgramArguments of [["/bin/bash", own], [own]]) {
      execFileSync("/usr/bin/plutil", ["-convert", "xml1", "-o", plist, "-"], {
        input: JSON.stringify({ ProgramArguments }),
      });
      const before = await readFile(plist, "utf8");
      installer(home, "switch_node");
      assert.equal(await readFile(plist, "utf8"), before);
    }
    assert.equal(await fetched(), "");
    await assert.rejects(readFile(join(home, "started")), "it did not run");
  },
);

test(
  "the Kubo installer adds the IPFS agent to an installed miner and points its node at it",
  { skip: process.platform !== "darwin" },
  async (t) => {
    const home = await mkdtemp(join(tmpdir(), "install-kubo-"));
    t.after(() => rm(home, { recursive: true, force: true }));
    const agents = join(home, "Library/LaunchAgents");
    await mkdir(agents, { recursive: true });
    const nodePlist = join(agents, "xyz.elephant.miner.node.plist");
    execFileSync("/usr/bin/plutil", ["-create", "xml1", nodePlist]);
    execFileSync("/usr/bin/plutil", [
      "-insert",
      "EnvironmentVariables",
      "-dictionary",
      nodePlist,
    ]);
    for (const name of ["curl", "launchctl", "ipfs"])
      await writeFile(join(home, name), "#!/bin/bash\nexit 0\n", {
        mode: 0o700,
      });
    const run = () =>
      execFileSync("/bin/bash", ["deploy/install-kubo-macos.sh"], {
        env: { PATH: home + ":/usr/bin:/bin", HOME: home },
        stdio: "pipe",
      });
    run();
    run(); // safe to rerun
    const value = (plist: string, key: string) =>
      execFileSync(
        "/usr/bin/plutil",
        ["-extract", key, "raw", "-o", "-", plist],
        {
          encoding: "utf8",
        },
      ).trim();
    assert.equal(
      value(nodePlist, "EnvironmentVariables.IPFS_API"),
      "http://127.0.0.1:5001",
    );
    assert.equal(
      value(join(agents, "xyz.elephant.miner.ipfs.plist"), "Label"),
      "xyz.elephant.miner.ipfs",
    );
  },
);

test(
  "the Kubo installer refuses to run without the ipfs binary",
  { skip: process.platform !== "darwin" },
  async (t) => {
    const home = await mkdtemp(join(tmpdir(), "install-kubo-"));
    t.after(() => rm(home, { recursive: true, force: true }));
    assert.throws(() =>
      execFileSync("/bin/bash", ["deploy/install-kubo-macos.sh"], {
        env: { PATH: "/usr/bin:/bin", HOME: home },
        stdio: "pipe",
      }),
    );
  },
);
