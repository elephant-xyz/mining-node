// Read an issue log a heartbeat points to (issue_log_uri = ipfs://<cid>).
//
//   npm run issue-log -- ipfs://<cid>
//
// The log is plain text on the miner's own IPFS node. It is fetched through
// the IPFS node at IPFS_API (default http://127.0.0.1:5001), which finds it
// while the miner's node is online. Public gateways such as ipfs.io refuse
// scripted requests, so a local IPFS node is the dependable way to read it.

import { ipfsApi } from "./ipfs.ts";

export async function readIssueLog(
  uri: string,
  send: typeof fetch = fetch,
  api = ipfsApi(),
) {
  const cid = uri.match(/^(?:ipfs:\/\/|\/ipfs\/)?([A-Za-z0-9]{46,})$/)?.[1];
  if (!cid) throw new Error("Give an ipfs://<cid> from issue_log_uri");
  const res = await send(api.replace(/\/+$/, "") + "/api/v0/cat?arg=" + cid, {
    method: "POST",
    signal: AbortSignal.timeout(120000),
  });
  if (!res.ok)
    throw new Error(
      `The IPFS node at ${api} cannot fetch ${cid} (HTTP ${res.status}); the miner's node may be offline`,
    );
  return res.text();
}

if (import.meta.main) {
  const [uri] = process.argv.slice(2);
  if (!uri) {
    console.error("Usage: npm run issue-log -- ipfs://<cid>");
    process.exit(2);
  }
  try {
    process.stdout.write(await readIssueLog(uri));
  } catch (e) {
    console.error(String(e instanceof Error ? e.message : e));
    process.exit(1);
  }
}
