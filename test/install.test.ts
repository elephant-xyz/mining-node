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
    for (const name of ["curl", "launchctl", "node"])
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
    assert.throws(run);
  },
);
