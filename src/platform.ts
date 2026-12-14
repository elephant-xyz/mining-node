import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { createHash } from "node:crypto";
import {
  mkdir,
  mkdtemp,
  readFile,
  rename,
  rm,
  writeFile,
} from "node:fs/promises";
import { join } from "node:path";
import { z } from "zod";
import AdmZip from "adm-zip";
import { verifiedPayload, type Updates } from "./updates.ts";

const manifest = z.strictObject({
  repository: z.string(),
  compatibility: z.literal(1),
  version: z
    .string()
    .regex(/^(0|[1-9]\d{0,7})\.(0|[1-9]\d{0,7})\.(0|[1-9]\d{0,7})$/),
  sha256: z.string().regex(/^[a-f0-9]{64}$/),
});
export async function rejected(directory: string) {
  try {
    return (await readFile(join(directory, "rejected"), "utf8")).trim();
  } catch (e) {
    if ((e as NodeJS.ErrnoException).code !== "ENOENT") throw e;
  }
}
export async function stagePlatform(
  cfg: Updates,
  asset: (name: string, max: number) => Promise<Buffer>,
  running: string,
) {
  const release = manifest.parse(
    JSON.parse(
      verifiedPayload(cfg, await asset("platform.json", 4096)).toString(),
    ),
  );
  const { version } = release;
  if (release.repository !== cfg.repository) throw Error("Wrong repository");
  const parts = running.split(".").map(Number);
  const delta = version
    .split(".")
    .map((v, i) => Number(v) - parts[i])
    .find((n) => n !== 0);
  if (!delta || delta < 0 || (await rejected(cfg.directory)) === version)
    return null;
  const bytes = await asset("mining-node.zip", 8 * 1024 * 1024);
  if (createHash("sha256").update(bytes).digest("hex") !== release.sha256)
    throw Error("Platform digest mismatch");
  await mkdir(cfg.directory, { recursive: true, mode: 0o700 });
  const target = join(cfg.directory, version);
  const temp = await mkdtemp(join(cfg.directory, ".install-"));
  try {
    await mkdir(join(temp, "src"));
    for (const entry of new AdmZip(bytes).getEntries()) {
      if (
        // .swift: the macOS OCR helper, compiled locally from the signed release.
        !/^(?:src\/[a-z0-9-]+\.(?:ts|swift)|package(?:-lock)?\.json)$/.test(
          entry.entryName,
        ) ||
        entry.header.size > 4 * 1024 * 1024
      )
        throw Error("Unexpected platform entry");
      await writeFile(join(temp, entry.entryName), entry.getData(), {
        flag: "wx",
      });
    }
    if (
      JSON.parse(await readFile(join(temp, "package.json"), "utf8")).version !==
      version
    )
      throw Error("Unexpected version");
    await readFile(join(temp, "src/app.ts"));
    await promisify(execFile)(
      "npm",
      ["ci", "--omit=dev", "--ignore-scripts", "--no-audit", "--no-fund"],
      {
        cwd: temp,
        timeout: 180000,
        env: { PATH: process.env.PATH, HOME: process.env.HOME },
      },
    );
    await writeFile(join(temp, ".sha256"), release.sha256);
    try {
      await rename(temp, target);
    } catch (e) {
      if ((await readFile(join(target, ".sha256"), "utf8")) !== release.sha256)
        throw e;
    }
    return version;
  } finally {
    await rm(temp, { recursive: true, force: true });
  }
}
