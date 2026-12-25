import { createPublicKey, randomUUID, verify, createHash } from "node:crypto";
import { mkdir, readFile, rename, writeFile, rm } from "node:fs/promises";
import { isAbsolute, join } from "node:path";
import AdmZip from "adm-zip";
import * as r from "@restatedev/restate-sdk";
import { z } from "zod";

export const updatesSchema = z.strictObject({
  repository: z.string().regex(/^[\w-]+\/[\w-][\w.-]*$/),
  directory: z.string().refine(isAbsolute),
  publicKey: z.string().refine((pem) => {
    try {
      const key = createPublicKey(pem);
      return (
        key.asymmetricKeyType === "ed25519" &&
        pem.trim().replaceAll("\r", "") ===
          key.export({ type: "spki", format: "pem" }).toString().trim()
      );
    } catch {
      return false;
    }
  }, "Expected an Ed25519 public key in SPKI PEM format"),
});
export type Updates = z.infer<typeof updatesSchema>;

// Pin the release signing key in the installed application, independently of
// the feed it authenticates. Only the supervisor can switch installed versions.
export function platformFeed(
  override: Updates | boolean = true,
): Updates | undefined {
  const directory = process.env.MINING_RELEASES;
  if (!override || !process.send || !directory || !isAbsolute(directory))
    return;
  if (override !== true)
    return override.directory === directory ? override : undefined;
  return {
    directory,
    repository: "elephant-xyz/mining-node",
    publicKey: `-----BEGIN PUBLIC KEY-----
MCowBQYDK2VwAyEAGCQqATUkDGKdek8V/weHkQQ0YlxTwqtvBRMLl8nKg5E=
-----END PUBLIC KEY-----`,
  };
}

const digest = (bytes: Buffer) =>
  createHash("sha256").update(bytes).digest("hex");

const metadata = z.strictObject({
  repository: z.string(),
  sequence: z.int().positive(),
  handlerApi: z.literal(1),
  handlers: z.record(
    z.string().regex(/^[a-z0-9][a-z0-9-]{0,62}$/),
    z.string().regex(/^[0-9a-f]{64}$/),
  ),
});
export function verifiedPayload(cfg: Updates, bytes: Buffer) {
  const envelope = z
    .strictObject({ payload: z.base64(), signature: z.base64() })
    .parse(JSON.parse(bytes.toString()));
  const payload = Buffer.from(envelope.payload, "base64");
  if (
    !verify(
      null,
      payload,
      cfg.publicKey,
      Buffer.from(envelope.signature, "base64"),
    )
  )
    throw Error("Invalid signature");
  return payload;
}
function decode(cfg: Updates, bytes: Buffer) {
  const payload = verifiedPayload(cfg, bytes);
  const parsed = metadata.parse(JSON.parse(payload.toString()));
  if (parsed.repository !== cfg.repository)
    throw Error("Unexpected repository");
  return { ...parsed, id: digest(payload) };
}
async function current(cfg: Updates) {
  try {
    return decode(cfg, await readFile(join(cfg.directory, "active.json")));
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
  }
}
export async function resolvePackage(
  cfg: Updates,
  county: string,
): Promise<{ packagePath: string; sha256: string } | undefined> {
  const active = await current(cfg);
  if (!active || !Object.hasOwn(active.handlers, county)) return;
  const sha256 = active.handlers[county];
  return { packagePath: join(cfg.directory, sha256 + ".zip"), sha256 };
}

export async function readIfAny(path: string) {
  try {
    return await readFile(path, "utf8");
  } catch (e) {
    if ((e as NodeJS.ErrnoException).code !== "ENOENT") throw e;
  }
}

export async function stage(path: string, bytes: Buffer) {
  const tmp = path + "." + randomUUID();
  try {
    await writeFile(tmp, bytes, { flag: "wx", mode: 0o600, flush: true });
    await rename(tmp, path);
  } finally {
    await rm(tmp, { force: true });
  }
}
const MiB = 1024 * 1024;
async function read(response: Response, limit: number) {
  if (!response.ok || !response.body) throw Error("Download failed");
  const chunks: Uint8Array[] = [];
  for await (const chunk of response.body) {
    limit -= chunk.length;
    if (limit < 0) throw Error("Oversized download");
    chunks.push(chunk);
  }
  return Buffer.concat(chunks);
}
export async function githubRelease(repository: string) {
  const api = "https://api.github.com/repos/" + repository + "/releases";
  const signal = AbortSignal.timeout(60_000);
  const headers = new Headers({ Accept: "application/vnd.github+json" });
  const token = process.env.GITHUB_TOKEN;
  if (token) headers.set("Authorization", "Bearer " + token);
  const latest = await fetch(api + "/latest", {
    headers,
    signal,
    redirect: "error",
  });
  const release = z
    .object({
      tag_name: z.string().optional(),
      prerelease: z.boolean().optional(),
      draft: z.boolean().optional(),
      assets: z.array(
        z.object({
          name: z.string(),
          id: z.int().positive(),
          digest: z.string().nullish(),
        }),
      ),
    })
    .parse(JSON.parse((await read(latest, 4 * MiB)).toString()));
  async function asset(name: string, limit: number) {
    const entry = release.assets.find((a) => a.name === name);
    if (!entry) throw Error("Missing asset");
    const downloadHeaders = new Headers(headers);
    downloadHeaders.set("Accept", "application/octet-stream");
    let response = await fetch(api + "/assets/" + entry.id, {
      headers: downloadHeaders,
      signal,
      redirect: "manual",
    });
    if (response.status === 302) {
      const target = new URL(response.headers.get("location") ?? "");
      if (
        target.protocol !== "https:" ||
        target.username ||
        target.password ||
        ![
          "https://release-assets.githubusercontent.com",
          "https://objects.githubusercontent.com",
        ].includes(target.origin)
      )
        throw Error("Unexpected redirect");
      response = await fetch(target, { redirect: "error", signal });
    }
    return read(response, limit);
  }
  return { ...release, asset };
}
async function latestRelease(cfg: Updates) {
  return (await githubRelease(cfg.repository)).asset;
}
async function install(cfg: Updates, previous: Status | null) {
  const asset = await latestRelease(cfg);
  const bytes = await asset("mining-node.json", MiB);
  const next = decode(cfg, bytes);
  const active = await current(cfg);
  for (const floor of [active, previous]) {
    if (
      floor?.sequence &&
      next.sequence <= floor.sequence &&
      next.id !== floor.id
    )
      throw Error("Rollback");
  }
  if (
    active &&
    Object.keys(active.handlers).some(
      (county) => !Object.hasOwn(next.handlers, county),
    )
  )
    throw Error("Incomplete snapshot");
  const pin = {
    sequence: next.sequence,
    id: next.id,
  };
  await mkdir(cfg.directory, { recursive: true, mode: 0o700 });
  for (const [county, sha] of Object.entries(next.handlers)) {
    const path = join(cfg.directory, sha + ".zip");
    const cached = await readFile(path).catch(() => undefined);
    if (cached && digest(cached) === sha) continue;
    const zip = await asset(county + ".zip", 8 * MiB);
    if (digest(zip) !== sha) throw Error("ZIP digest mismatch");
    const entries = new AdmZip(zip).getEntries();
    const entry = entries[0];
    if (
      entries.length !== 1 ||
      entry.entryName !== "handler.js" ||
      entry.isDirectory ||
      ![0, 8].includes(entry.attr >>> 28) ||
      entry.header.size > 8 * MiB ||
      !entry.getData().length
    )
      throw Error("Invalid handler ZIP");
    await stage(path, zip);
  }
  // Switch the entire snapshot only after every ZIP is ready. Retain old batch pins.
  if (active?.id !== next.id)
    await stage(join(cfg.directory, "active.json"), bytes);
  return pin;
}
type Status = {
  checkedAt: number;
  sequence?: number;
  id?: string;
  result: "active" | "failed";
};
import { stagePlatform } from "./platform.ts";
import versionInfo from "../package.json" with { type: "json" };
export const runningVersion = versionInfo.version;
// Restate keeps staged versions across restarts and changes of signing key.
// Only act on a check made for the current install and running version.
export function platformCheckId({ repository, directory, publicKey }: Updates) {
  return digest(
    Buffer.from(
      JSON.stringify([repository, directory, publicKey, runningVersion]),
    ),
  );
}
type PlatformStatus = {
  checkedAt: number;
  checkId?: string;
  result: "failed" | "staged" | "current";
  version?: string;
};
export const nodeUpdater = r.object({
  name: "NodeUpdater",
  handlers: {
    platform: r.handlers.object.exclusive(
      { ingressPrivate: true },
      async (ctx: r.ObjectContext, cfg: Updates) => {
        const previous = await ctx.get<PlatformStatus>("platform");
        const checkedAt = await ctx.date.now();
        const checkId = platformCheckId(cfg);
        if (
          previous &&
          // The release before staged this one: skip as long as it would, in
          // case it has to end this call after a rollback.
          (previous.checkId === checkId ||
            previous.version === runningVersion) &&
          checkedAt - previous.checkedAt < 900000
        )
          return;
        const status = await ctx.run(
          "check-runtime",
          async (): Promise<PlatformStatus> => {
            try {
              const version = await stagePlatform(
                cfg,
                await latestRelease(cfg),
                runningVersion,
              );
              return version
                ? { checkedAt, checkId, result: "staged", version }
                : { checkedAt, checkId, result: "current" };
            } catch {
              // What is staged stays staged, and an update may be waiting.
              return {
                ...(previous?.checkId === checkId ? previous : {}),
                checkedAt,
                checkId,
                result: "failed",
              };
            }
          },
        );
        ctx.set("platform", status);
      },
    ),
    platformStatus: r.handlers.object.shared(
      async (ctx: r.ObjectSharedContext) => ctx.get<PlatformStatus>("platform"),
    ),
    reconcile: r.handlers.object.exclusive(
      { ingressPrivate: true },
      async (ctx: r.ObjectContext, input: Updates) => {
        const previous = await ctx.get<Status>("status");
        const checkedAt = await ctx.date.now();
        if (previous && checkedAt - previous.checkedAt < 900_000) return;
        // Keep authorization, redirect URLs and exceptions within the side effect.
        const status = await ctx.run(
          "github-release",
          async (): Promise<Status> => {
            try {
              return {
                ...(await install(input, previous)),
                checkedAt,
                result: "active",
              };
            } catch {
              return { ...previous, checkedAt, result: "failed" };
            }
          },
        );
        ctx.set("status", status);
      },
    ),
    status: r.handlers.object.shared(async (ctx: r.ObjectSharedContext) =>
      ctx.get<Status>("status"),
    ),
  },
});
