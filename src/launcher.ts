import { existsSync } from "node:fs";
import { chmod, mkdir, readlink, symlink } from "node:fs/promises";
import { homedir } from "node:os";
import { delimiter, dirname, isAbsolute, join, resolve, sep } from "node:path";
import { readIfAny, stage } from "./updates.ts";

const OURS =
  "# The elephant-miner command. The node keeps this file up to date.";
const quote = (text: string) => `'${text.replaceAll("'", `'\\''`)}'`;

/** Runs the commands of whichever release is current. */
const script = (root: string, node: string) => `#!/bin/sh
${OURS}
cd ${quote(root)} || exit
read -r release < releases/current || [ "$release" ] || exit
if [ ! -f "releases/$release/src/county-cli.ts" ]; then
  echo "The installed release $release has no commands. It runs the counties that have enabled: true in config.yaml." >&2
  exit 1
fi
unset INIT_CWD
exec ${quote(node)} "releases/$release/src/county-cli.ts" "$@"
`;

/** Links the launcher where a shell finds it, but never over something else. */
async function link(launcher: string, node: string, root: string) {
  const own = join(homedir(), ".local/bin");
  // No shell looks in the folder of the installation's own Node.js.
  const folders = node.startsWith(root + sep) ? [own] : [dirname(node), own];
  for (const folder of folders) {
    const path = join(folder, "elephant-miner");
    try {
      if (folder === own) await mkdir(own, { recursive: true });
      await symlink(launcher, path);
      return path;
    } catch (e) {
      if ((e as NodeJS.ErrnoException).code === "EEXIST") {
        if ((await readlink(path).catch(() => null)) === launcher) return path;
        throw Error(`${path} is something else`);
      }
      if (folder === own) throw e;
    }
  }
}

/**
 * Puts the elephant-miner command of an installation in place and returns a
 * line about it. It never throws: mining does not depend on the command.
 */
export async function installLauncher(root: string) {
  const launcher = join(root, "bin/elephant-miner");
  let instead = "";
  try {
    // Not process.execPath: Homebrew's has a version in it, which goes away.
    const node =
      (process.env.PATH ?? "")
        .split(delimiter)
        .map((folder) => join(folder, "node"))
        .find((path) => isAbsolute(path) && existsSync(path)) ??
      process.execPath;
    const text = script(root, node);
    const old = await readIfAny(launcher);
    if (old !== undefined && !old.includes(OURS))
      throw Error(`${launcher} is something else`);
    if (old !== text) {
      await mkdir(dirname(launcher), { recursive: true });
      await stage(launcher, Buffer.from(text));
    }
    await chmod(launcher, 0o755);
    instead = ` Use ${launcher} instead.`;
    // A second node beside the installed one must not take its name.
    if (root !== join(homedir(), ".local/share/elephant-miner"))
      return `To control the counties: ${launcher} status`;
    const path = (await link(launcher, node, root))!;
    const found = process.env.PATH?.split(delimiter).includes(dirname(path));
    return (
      "To control the counties: elephant-miner status" +
      (found
        ? ""
        : `. If your shell does not find it, add ${dirname(path)} to PATH`)
    );
  } catch (e) {
    return `The elephant-miner command is not in place: ${(e as Error).message}.${instead}`;
  }
}

if (import.meta.main)
  console.log(await installLauncher(resolve(process.argv[2])));
