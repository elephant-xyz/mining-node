// Pin a source document to IPFS through a Kubo RPC provider (Filebase by default) and prove
// it is publicly retrievable before anything records its CID.
//
// Same transport and credentials as the Oracle's CAR uploads: Kubo RPC on
// https://rpc.filebase.io with bearer token base64(ACCESS_KEY:SECRET_KEY:BUCKET), or any Kubo
// RPC endpoint (IPFS_API + IPFS_API_TOKEN). Credentials come from the environment only and
// are never logged or stored. The CID is CIDv1 with raw leaves (Kubo's default for
// cid-version=1), the form Persist's file sync verifies.
import { createHash } from "node:crypto";

export const FILEBASE_RPC = "https://rpc.filebase.io";
export const FILEBASE_GATEWAY = "https://ipfs.filebase.io";

export type PinConfig = { api: string; gateway: string; token: string };
export type Pinned = {
  cid: string;
  ipfsUrl: string; // ipfs://<cid>
  gatewayUrl: string;
  bytes: number;
  sha256: string;
};
export type Pin = (
  bytes: Uint8Array,
  fileName: string,
  contentType: string,
) => Promise<Pinned>;

export function pinConfigFromEnv(env = process.env): PinConfig {
  const gateway = (env.ELEPHANT_CAR_GATEWAY ?? FILEBASE_GATEWAY).replace(
    /\/+$/,
    "",
  );
  if (env.IPFS_API && env.IPFS_API_TOKEN)
    return {
      api: env.IPFS_API.replace(/\/+$/, ""),
      gateway,
      token: env.IPFS_API_TOKEN,
    };
  const { FILEBASE_ACCESS_KEY, FILEBASE_SECRET_KEY, FILEBASE_BUCKET } = env;
  if (!FILEBASE_ACCESS_KEY || !FILEBASE_SECRET_KEY || !FILEBASE_BUCKET)
    throw Error(
      "Set FILEBASE_ACCESS_KEY, FILEBASE_SECRET_KEY and FILEBASE_BUCKET (or IPFS_API and IPFS_API_TOKEN) to pin documents",
    );
  return {
    api: FILEBASE_RPC,
    gateway,
    token: Buffer.from(
      `${FILEBASE_ACCESS_KEY}:${FILEBASE_SECRET_KEY}:${FILEBASE_BUCKET}`,
    ).toString("base64"),
  };
}

export const sha256Hex = (bytes: Uint8Array) =>
  createHash("sha256").update(bytes).digest("hex");

// Add and pin one file, then read it back through the gateway and require the bytes to hash
// to the original sha256. Throws on any mismatch; nothing is returned unverified.
export function ipfsPinner(
  config: PinConfig,
  { fetchImpl = fetch, timeoutMs = 300000, readbackTries = 4 } = {},
): Pin {
  return async (bytes, fileName, contentType) => {
    const sha256 = sha256Hex(bytes);
    const form = new FormData();
    form.append(
      "file",
      new Blob([new Uint8Array(bytes)], { type: contentType }),
      fileName,
    );
    const res = await fetchImpl(
      `${config.api}/api/v0/add?cid-version=1&pin=true`,
      {
        method: "POST",
        headers: { authorization: `Bearer ${config.token}` },
        body: form,
        signal: AbortSignal.timeout(timeoutMs),
      },
    );
    const body = await res.text();
    if (!res.ok) throw Error(`IPFS add returned HTTP ${res.status}`);
    const last = body.trim().split("\n").filter(Boolean).at(-1);
    const cid = last ? (JSON.parse(last) as { Hash?: unknown }).Hash : null;
    if (typeof cid !== "string" || !/^baf[a-z2-7]+$/.test(cid))
      throw Error("IPFS add returned no CIDv1");
    const gatewayUrl = `${config.gateway}/ipfs/${cid}`;
    // A fresh pin can take a moment to be served; retry the readback a few times.
    let readback = "";
    for (let attempt = 0; attempt < readbackTries; attempt++) {
      try {
        const got = await fetchImpl(gatewayUrl, {
          signal: AbortSignal.timeout(timeoutMs),
        });
        if (got.ok) {
          readback = sha256Hex(new Uint8Array(await got.arrayBuffer()));
          if (readback === sha256) break;
        } else readback = `HTTP ${got.status}`;
      } catch (e) {
        readback = String(e);
      }
      await new Promise((r) => setTimeout(r, 2000 * 2 ** attempt));
    }
    if (readback !== sha256)
      throw Error(`Gateway readback of ${cid} did not match (${readback})`);
    return {
      cid,
      ipfsUrl: `ipfs://${cid}`,
      gatewayUrl,
      bytes: bytes.byteLength,
      sha256,
    };
  };
}
