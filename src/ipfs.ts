// The node's own IPFS node (Kubo). elephant-cli uploads the CAR and tables to
// the RPC API named by IPFS_API, and to http://127.0.0.1:5001 when it is unset.
// On that local node the upload is the publication: the node itself serves the
// content to Atlas and the IPFS network, so check it is up before uploading.

import { Blocked } from "./mortgage-publish.ts";

export const LOCAL_IPFS_API = "http://127.0.0.1:5001";

/** The RPC API elephant-cli will upload to, without a trailing slash. */
export function ipfsApi(env: NodeJS.ProcessEnv = process.env) {
  return (env.IPFS_API || LOCAL_IPFS_API).replace(/\/+$/, "");
}

/** Whether the API is a Kubo running on this machine. */
export function isLocalApi(api: string) {
  try {
    const { hostname } = new URL(api);
    return ["127.0.0.1", "localhost", "[::1]", "::1"].includes(hostname);
  } catch {
    return false;
  }
}

/**
 * Throw Blocked when the upload target is this machine's Kubo and it does not
 * answer, so the county reports BLOCKED instead of failing mid-upload. A remote
 * API, such as a hosted pinning service, is left to elephant-cli to check.
 */
export async function checkLocalIpfs(
  env: NodeJS.ProcessEnv = process.env,
  request: typeof fetch = fetch,
  timeoutMs = 10000,
) {
  const api = ipfsApi(env);
  if (!isLocalApi(api)) return;
  let reason: string;
  try {
    const res = await request(api + "/api/v0/id", {
      method: "POST",
      signal: AbortSignal.timeout(timeoutMs),
    });
    if (res.ok) {
      const body = (await res.json()) as { ID?: unknown };
      if (typeof body.ID === "string" && body.ID) return;
      reason = "answered without a peer ID";
    } else reason = "answered HTTP " + res.status;
  } catch (e) {
    reason = e instanceof Error ? e.message : String(e);
  }
  throw new Blocked(
    `The local IPFS node at ${api} is not available (${reason}). ` +
      "Start it with: launchctl kickstart gui/$(id -u)/xyz.elephant.miner.ipfs",
  );
}
