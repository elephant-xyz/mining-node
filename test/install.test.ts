import { test } from "node:test";
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtemp, mkdir, writeFile, rm } from "node:fs/promises";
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
