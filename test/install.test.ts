import { test, type TestContext } from "node:test";
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import {
  mkdtemp,
  mkdir,
  readFile,
  readlink,
  rm,
  stat,
  writeFile,
} from "node:fs/promises";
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
    const { home, root, version, executable, script, fetched } =
      await homeWithNode(t);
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

    // Another version, for which the pinned digest is not the right one.
    await rm(join(home, "shasum"));
    const next = () =>
      installer(home, "NODE_VERSION=99.0.0; install_node; echo done");
    assert.throws(next, /does not match its checksum/);
    assert.deepEqual(run(), expected, "the one there stays");
    await executable(join(home, "shasum"), script("cat >/dev/null"));
    assert.match(next(), /done/);
    assert.equal(await readlink(join(root, "node")), "node-v99.0.0");
  },
);

for (const start of ["directly", "through the start script"])
  test(
    `the one-line installer moves an installed node that starts ${start} to the official Node.js`,
    { skip: process.platform !== "darwin" },
    async (t) => {
      const { home, root, version, executable, script, fetched } =
        await homeWithNode(t);
      const direct = start === "directly";
      const old = join(home, "homebrew/node");
      const node = join(root, "node/bin/node");
      const supervisor = join(root, "bin/supervisor.mjs");
      const startNode = join(root, "bin/start-node.sh");
      const plist = join(
        home,
        "Library/LaunchAgents/xyz.elephant.miner.node.plist",
      );
      await mkdir(join(home, "homebrew"));
      await mkdir(join(root, "releases/test/src"), { recursive: true });
      await writeFile(join(root, "releases/current"), "test");
      await writeFile(join(root, "releases/test/src/app.ts"), "");
      for (const path of [
        join(root, "bin/restate-server"),
        ...["launchctl", "ipfs", "curl", ...(direct ? [] : ["gh"])].map(
          (name) => join(home, "homebrew", name),
        ),
      ])
        await executable(path, script("exit 0"));
      const setUp = async (probe: number) => {
        await rm(join(home, "Library/LaunchAgents"), { recursive: true });
        await executable(old, script(`[ "$1" != -e ] || exit ${probe}`));
        execFileSync("/bin/bash", ["deploy/install-macos.sh"], {
          env: { PATH: join(home, "homebrew") + ":/usr/bin:/bin", HOME: home },
          stdio: "pipe",
        });
        return read();
      };
      const read = async () => ({
        agent: JSON.parse(
          execFileSync(
            "/usr/bin/plutil",
            ["-convert", "json", "-o", "-", plist],
            { encoding: "utf8" },
          ),
        ),
        text: direct ? "" : await readFile(startNode, "utf8"),
      });
      const { agent, text } = await setUp(3);
      const { PATH } = agent.EnvironmentVariables;
      const switched = {
        agent: direct
          ? {
              ...agent,
              ProgramArguments: [node, supervisor],
              EnvironmentVariables: {
                ...agent.EnvironmentVariables,
                PATH: `${join(root, "node/bin")}:${PATH}`,
              },
            }
          : agent,
        text: text.replace(
          `exec "${old}"`,
          `export PATH="${join(root, "node/bin")}:$PATH"\nexec "${node}"`,
        ),
      };
      assert.notDeepEqual(switched, { agent, text });

      // One without the shared locks stays, wherever it is.
      assert.equal(installer(home, "switch_node"), "");
      assert.deepEqual(await read(), { agent, text });
      assert.equal(await fetched(), "");

      // One with them, and one that is gone.
      for (const gone of [false, true]) {
        await setUp(0);
        if (gone) await rm(old);
        // A start script left over from another way to start says nothing.
        if (direct)
          await writeFile(startNode, `exec "${node}" "${supervisor}"\n`);
        assert.match(
          installer(home, "switch_node"),
          /launchctl bootout gui\/\d+\/xyz\.elephant\.miner\.node/,
        );
        assert.deepEqual(await read(), switched);
        assert.equal((await stat(plist)).mode & 0o777, 0o600);
        if (!direct) assert.equal((await stat(startNode)).mode & 0o777, 0o700);
      }

      await executable(
        node,
        script(`[ "$1" = --version ] && echo v${version} || exit 3`),
      );
      await rm(join(root, "node"));
      assert.equal(installer(home, "switch_node"), "");
      assert.deepEqual(await read(), switched);
      assert.equal(await readlink(join(root, "node")), "node-v" + version);
    },
  );

test(
  "the one-line installer neither changes nor runs an agent that it did not write",
  { skip: process.platform !== "darwin" },
  async (t) => {
    const { home, root, executable, script, fetched } = await homeWithNode(t);
    const plist = join(
      home,
      "Library/LaunchAgents/xyz.elephant.miner.node.plist",
    );
    const supervisor = join(root, "bin/supervisor.mjs");
    const startNode = join(root, "bin/start-node.sh");
    const own = join(home, "own.sh");
    const node = join(home, "own/node");
    await mkdir(join(home, "own"));
    for (const path of [own, node])
      await executable(path, script('touch "$HOME/started"'));
    for (const agent of [
      { ProgramArguments: ["/bin/bash", own] },
      { ProgramArguments: [own] },
      { ProgramArguments: [own, supervisor] },
      { ProgramArguments: [node, "/custom/entry.js"] },
      { ProgramArguments: [node, supervisor, "--more"] },
      { Program: own, ProgramArguments: [node, supervisor] },
      { ProgramArguments: ["/bin/bash", startNode], script: "readonly PATH\n" },
      { ProgramArguments: ["/bin/bash", startNode], option: " --more" },
      {},
    ] as { script?: string; option?: string }[]) {
      // The installer's own, except for one detail.
      const text = `#!/bin/bash
# Gives the node the GitHub CLI's login for its Atlas pull requests.
if [ -z "\${ATLAS_GITHUB_TOKEN:-}" ] && token=$("/gh" auth token --hostname github.com 2>/dev/null); then
  export ATLAS_GITHUB_TOKEN="$token"
fi
${agent.script ?? ""}exec "${node}"${agent.option ?? ""} "${supervisor}"
`;
      await writeFile(startNode, text);
      execFileSync("/usr/bin/plutil", ["-convert", "xml1", "-o", plist, "-"], {
        input: JSON.stringify({
          EnvironmentVariables: { PATH: "/usr/bin:/bin" },
          ...agent,
        }),
      });
      const before = await readFile(plist, "utf8");
      installer(home, "switch_node");
      assert.equal(await readFile(plist, "utf8"), before);
      assert.equal(await readFile(startNode, "utf8"), text);
    }
    assert.equal(await fetched(), "");
    await assert.rejects(readFile(join(home, "started")), /ENOENT/);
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
