import { execFile } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import {
  mkdir,
  readFile,
  readdir,
  rename,
  rm,
  writeFile,
} from "node:fs/promises";
import { join, resolve } from "node:path";
import { promisify } from "node:util";
import { gunzip } from "node:zlib";
import { unpackTar } from "modern-tar";
import { githubRelease, stage } from "./updates.ts";

export type CliRelease = { version: string; binary: string; sha256: string };

// A batch can hold the returned executable across several collection runs.
// Release the process pins on restart, when those in-memory clients are gone.
const resolvedBinaries = new Set<string>();
export function isCliInUse(path: string) {
  return (
    resolvedBinaries.has(path) ||
    (process.env.ELEPHANT_CLI_BIN &&
      resolve(process.env.ELEPHANT_CLI_BIN) === path)
  );
}

export function cliAsset(platform: string, arch: string) {
  const cpu = arch === "arm64" ? "aarch64" : arch === "x64" ? "x86_64" : null;
  // The static Linux build also works on hosts without glibc.
  const target =
    platform === "darwin"
      ? "apple-darwin"
      : platform === "linux"
        ? "unknown-linux-musl"
        : null;
  if (!cpu || !target)
    throw Error(`Unsupported elephant-cli platform: ${platform}/${arch}`);
  return `elephant-cli-${cpu}-${target}.tar.gz`;
}

/** Whether `hash --base-car` reads a CAR as `pack-car.ts` packs it. */
export function readsPackedBase(version: string) {
  const [major, minor] = version.split(".").map(Number);
  return major > 2 || (major === 2 && minor >= 20);
}

const sha256 = (data: Uint8Array) =>
  createHash("sha256").update(data).digest("hex");
const MiB = 1024 * 1024;

async function checkVersion(path: string, version: string) {
  const { stdout } = await promisify(execFile)(path, ["--version"], {
    timeout: 10000,
    env: { PATH: process.env.PATH, HOME: process.env.HOME },
  });
  if (stdout.trim() !== "elephant-cli " + version)
    throw Error(`Expected elephant-cli ${version}`);
}

// Check GitHub on every run. Only the verified release archive is cached as
// an input. The executable can be repaired from it without a second download.
export async function ensureElephantCli(root: string): Promise<CliRelease> {
  const name = cliAsset(process.platform, process.arch);
  const release = await githubRelease("elephant-xyz/elephant-cli");
  const tag = release.tag_name;
  if (
    release.prerelease !== false ||
    release.draft !== false ||
    !tag ||
    !/^v[1-9]\d{0,7}\.(0|[1-9]\d{0,7})\.(0|[1-9]\d{0,7})$/.test(tag)
  )
    throw Error("Expected a stable elephant-cli release");
  const version = tag.slice(1);
  const parts = version.split(".").map(Number);
  if (parts[0] < 2 || (parts[0] === 2 && parts[1] < 2))
    throw Error("elephant-cli lacks OCR or Seedless Mortgage hashing");
  const digest = release.assets.find((a) => a.name === name)?.digest;
  if (!digest || !/^sha256:[0-9a-f]{64}$/.test(digest))
    throw Error("Missing elephant-cli release asset or SHA256 for " + name);
  const hash = digest.slice(7);
  const cache = resolve(root, ".elephant-cli");
  await mkdir(cache, { recursive: true, mode: 0o700 });
  // Keep previous installs for running and resumed publishes. Never move
  // backwards or silently replace the bytes of an already installed tag.
  for (const entry of await readdir(cache)) {
    const match = /^(\d+\.\d+\.\d+)-([a-f0-9]{64})$/.exec(entry);
    if (!match) continue;
    const delta = match[1]
      .split(".")
      .map((n, i) => Number(n) - parts[i])
      .find((n) => n !== 0);
    if ((delta ?? 0) > 0 || (!delta && match[2] !== hash))
      throw Error("elephant-cli release rollback or replacement");
  }
  const archive = join(cache, hash + ".tar.gz");
  let bytes = await readFile(archive).catch(() => undefined);
  if (!bytes || sha256(bytes) !== hash) {
    bytes = await release.asset(name, 32 * MiB);
    if (sha256(bytes) !== hash)
      throw Error("elephant-cli archive SHA256 mismatch");
    await stage(archive, bytes);
  }
  const tar = await promisify(gunzip)(bytes, { maxOutputLength: 96 * MiB });
  const entries = await unpackTar(tar, { strict: true });
  const file = entries[0];
  if (
    entries.length !== 1 ||
    file.header.name !== "elephant-cli" ||
    file.header.type !== "file" ||
    !file.data?.length
  )
    throw Error("Invalid elephant-cli release archive");

  const binary = join(cache, version + "-" + hash);
  const installed = await readFile(binary).catch(() => undefined);
  if (!installed?.equals(file.data)) {
    const tmp = binary + "." + randomUUID();
    try {
      await writeFile(tmp, file.data, { flag: "wx", mode: 0o700 });
      await checkVersion(tmp, version);
      await rename(tmp, binary);
    } finally {
      await rm(tmp, { force: true });
    }
  } else {
    await checkVersion(binary, version);
  }
  resolvedBinaries.add(binary);
  return { version, binary, sha256: hash };
}
