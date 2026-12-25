// Brings the operator dashboard to an installation. The dashboard has releases
// of its own: the node installs the first one as a separate launchd agent, and
// from then on it updates itself. Its server uses `stageDashboard` too, so this
// file imports nothing but Node.
import { execFile } from "node:child_process";
import { createHash, verify } from "node:crypto";
import { existsSync } from "node:fs";
import {
  mkdir,
  mkdtemp,
  readdir,
  readFile,
  rename,
  rm,
  writeFile,
} from "node:fs/promises";
import { homedir } from "node:os";
import { delimiter, join, resolve } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { promisify } from "node:util";

const LABEL = "xyz.elephant.miner.ui";
const MiB = 1024 * 1024;
const DAY = 86_400_000;
const run = promisify(execFile);

/** Pinned here, as the node's own feed is in updates.ts. */
export const dashboardFeed = {
  repository: "elephant-xyz/mining-node",
  publicKey: `-----BEGIN PUBLIC KEY-----
MCowBQYDK2VwAyEAGCQqATUkDGKdek8V/weHkQQ0YlxTwqtvBRMLl8nKg5E=
-----END PUBLIC KEY-----`,
};

const byVersion = (a: string, b: string) =>
  a.localeCompare(b, "en", { numeric: true });

export async function download(url: string, limit: number) {
  const response = await fetch(url, { signal: AbortSignal.timeout(120_000) });
  if (!response.ok || !response.body)
    throw Error(`${url} answered ${response.status}`);
  const chunks: Uint8Array[] = [];
  for await (const chunk of response.body) {
    limit -= chunk.length;
    if (limit < 0) throw Error(`${url} is too large`);
    chunks.push(chunk);
  }
  return Buffer.concat(chunks);
}

/**
 * Puts the newest signed dashboard release into `directory`, if it is newer
 * than the running one and did not fail here before, and returns its version.
 * Costs one request to GitHub's API: the files themselves do not count there.
 */
export async function stageDashboard(
  directory: string,
  running: string,
  { repository, publicKey } = dashboardFeed,
): Promise<string | undefined> {
  // Not the latest release: that one is always the node's.
  const tags: { ref: string }[] = JSON.parse(
    (
      await download(
        `https://api.github.com/repos/${repository}/git/matching-refs/tags/ui-v`,
        4 * MiB,
      )
    ).toString(),
  );
  const version = tags
    .flatMap(
      ({ ref }) => /^refs\/tags\/ui-v(\d+\.\d+\.\d+)$/.exec(ref)?.[1] ?? [],
    )
    .toSorted(byVersion)
    .at(-1);
  if (!version || byVersion(version, running) <= 0) return;
  const rejected = await readFile(join(directory, "rejected"), "utf8").catch(
    () => "",
  );
  if (rejected.trim() === version) return;
  const target = join(directory, version);
  if (existsSync(target)) return version;

  const files = `https://github.com/${repository}/releases/download/ui-v${version}/`;
  const envelope = JSON.parse(
    (await download(files + "ui.json", 4096)).toString(),
  );
  const payload = Buffer.from(envelope.payload, "base64");
  const signature = Buffer.from(envelope.signature, "base64");
  if (!verify(null, payload, publicKey, signature))
    throw Error("The dashboard's signature is not valid");
  const release = JSON.parse(payload.toString());
  if (
    release.component !== "ui" ||
    release.repository !== repository ||
    release.compatibility !== 1 ||
    release.version !== version
  )
    throw Error(`The signature is not for dashboard ${version}`);
  const zip = await download(files + "ui.zip", 16 * MiB);
  if (createHash("sha256").update(zip).digest("hex") !== release.sha256)
    throw Error("The dashboard does not match its signature");

  await mkdir(directory, { recursive: true, mode: 0o700 });
  const temp = await mkdtemp(join(directory, ".install-"));
  try {
    const archive = join(temp, "ui.zip");
    await writeFile(archive, zip);
    const { stdout } = await run("unzip", ["-Z1", archive]);
    for (const name of stdout.trimEnd().split("\n"))
      if (
        !/^(package\.json|src\/app\.ts|dist\/(server|page)(\/[\w@-][\w.@-]*)+)$/.test(
          name,
        )
      )
        throw Error(`The dashboard holds an unexpected file: ${name}`);
    await run("unzip", ["-q", archive, "-d", temp]);
    await rm(archive);
    await rename(temp, target);
  } finally {
    await rm(temp, { recursive: true, force: true });
  }
  // What runs now stays, in case the new one does not start.
  for (const name of await readdir(directory))
    if (/^(\d+\.\d+\.\d+|\.install-.+)$/.test(name))
      if (name !== version && name !== running)
        await rm(join(directory, name), { recursive: true, force: true });
  return version;
}

/** The launchd agent. Never give it the node's environment: that has secrets. */
export function dashboardAgent(root: string, env: NodeJS.ProcessEnv) {
  const log = join(root, "logs", LABEL + ".log");
  const { PATH = "", MINING_CONFIG } = env;
  return {
    Label: LABEL,
    ProgramArguments: [
      // Not process.execPath: Homebrew's has a version in it, which goes away.
      PATH.split(delimiter)
        .map((folder) => join(folder, "node"))
        .find((path) => existsSync(path)) ?? process.execPath,
      join(root, "bin/supervisor.mjs"),
    ],
    WorkingDirectory: root,
    EnvironmentVariables: {
      PATH,
      MINING_RELEASES: join(root, "ui-releases"),
      ...(MINING_CONFIG && { MINING_CONFIG: resolve(MINING_CONFIG) }),
      ...Object.fromEntries(
        Object.entries(env).filter(([name]) =>
          /^MINING_(RESTATE_ADMIN|RESTATE_INGRESS|WORKER)_PORT$/.test(name),
        ),
      ),
    },
    StandardOutPath: log,
    StandardErrorPath: log,
    RunAtLoad: true,
    KeepAlive: true,
    ThrottleInterval: 15,
    Nice: 10,
  };
}

/** Installs the dashboard once and returns a line about it, if it did. */
export async function installDashboard(
  root: string,
  settings: () => Promise<{ dashboard?: boolean }>,
  feed = dashboardFeed,
) {
  const plist = join(homedir(), "Library/LaunchAgents", LABEL + ".plist");
  const installed = existsSync(plist);
  const releases = join(root, "ui-releases");
  // A dashboard writes this once it runs, and looks for its updates itself:
  // only then the supervisor can go back from one that does not start.
  const ran = existsSync(join(releases, "checked"));
  if (installed && ran) return;
  if ((await settings()).dashboard === false) return;
  const current = join(releases, "current");
  const version = ran
    ? undefined
    : await stageDashboard(
        releases,
        await readFile(current, "utf8").catch(() => "0.0.0"),
        feed,
      );
  if (version) {
    await writeFile(current + ".new", version);
    await rename(current + ".new", current);
  } else if (!existsSync(current)) return; // Nothing is released yet.
  // The one there never started; launchd takes the new one at its next try.
  if (installed) return version && `The dashboard is replaced by ${version}`;
  const plutil = run("plutil", ["-convert", "xml1", "-o", plist, "-"]);
  plutil.child.stdin!.end(JSON.stringify(dashboardAgent(root, process.env)));
  await plutil;
  try {
    await run("launchctl", ["bootstrap", `gui/${process.getuid!()}`, plist]);
  } catch (e) {
    await rm(plist); // So that the next try starts over.
    throw e;
  }
  return "The dashboard runs at http://miner.localhost, or http://localhost:18888";
}

/**
 * Prints where the dashboard is and opens it, for `elephant-miner dashboard`.
 * Waits while the node still installs it.
 */
export async function showDashboard(
  root: string,
  log: (line: string) => void = console.log,
  wait = 180_000,
) {
  const plist = join(homedir(), "Library/LaunchAgents", LABEL + ".plist");
  const setting = "EnvironmentVariables.DASHBOARD_PORT";
  // One that ran before needs a moment; the first one has to be downloaded.
  const ran = existsSync(join(root, "ui-releases/checked"));
  const end = Date.now() + (ran ? Math.min(wait, 15_000) : wait);
  for (let said = false; ; said = true) {
    const port = await run("plutil", ["-extract", setting, "raw", plist]).then(
      ({ stdout }) => stdout.trim(),
      () => "18888",
    );
    const session = await fetch(`http://127.0.0.1:${port}/api/session`, {
      signal: AbortSignal.timeout(5_000),
    })
      .then((r) => r.json() as Promise<{ addresses?: Record<string, string> }>)
      .catch(() => null);
    const { here = "", network, tailnet } = session?.addresses ?? {};
    // Another program on this port could name anything to open.
    if (/^http:\/\/[\w-]+\.localhost(:\d+)?$/.test(here)) {
      log(`Dashboard on this Mac:  ${here}`);
      if (network) log(`In the same network:    ${network}`);
      if (tailnet) log(`Over Tailscale:         ${tailnet}`);
      if (process.stdout.isTTY && !process.env.SSH_CONNECTION)
        await run("open", [here]).catch(() => {});
      return;
    }
    if (Date.now() >= end)
      throw Error(
        ran
          ? `The dashboard does not answer. See ${join(root, "logs", LABEL + ".log")}`
          : `The dashboard is not installed yet. See ${join(root, "logs/xyz.elephant.miner.node.log")}`,
      );
    if (!said)
      log(
        ran
          ? "Waiting for the dashboard"
          : "The node is installing the dashboard. This takes about two minutes",
      );
    await sleep(Math.min(wait, 2_000));
  }
}

/**
 * Installs the dashboard on a supervised Mac: soon after the start, and again
 * ten minutes after a failure or every day. Mining never waits for it.
 */
export function bringDashboard(
  root: string,
  settings: () => Promise<{ dashboard?: boolean }>,
) {
  if (
    process.platform !== "darwin" ||
    !process.send ||
    // A second node beside the installed one has no dashboard of its own.
    root !== join(homedir(), ".local/share/elephant-miner")
  )
    return;
  const attempt = async () => {
    let wait = DAY;
    try {
      const line = await installDashboard(root, settings);
      if (line) console.log(line);
    } catch (e) {
      wait = 600_000;
      console.warn(
        `The dashboard is not installed: ${(e as Error).message}. Trying again in 10 minutes`,
      );
    }
    setTimeout(attempt, wait).unref();
  };
  setTimeout(attempt, 60_000).unref();
}
