// Read an issue log a heartbeat points to (issue_log_uri = ipfs://<cid>).
//
//   npm run issue-log -- ipfs://<cid> [--key ~/.age/elephant-team-logs.key]
//   npm run issue-log -- ./issue-log.age
//
// The log is fetched through the IPFS node at IPFS_API (default
// http://127.0.0.1:5001), which finds it on the miner's node while that node
// is online, and decrypted with the team's age private key. The key file is
// read from --key, AGE_IDENTITY_FILE or ~/.age/elephant-team-logs.key.

import { readFile } from "node:fs/promises";
import { homedir } from "node:os";
import { join } from "node:path";
import { Decrypter } from "age-encryption";
import { ipfsApi } from "./ipfs.ts";

export function identitiesIn(text: string) {
  return text
    .split("\n")
    .map((l) => l.trim())
    .filter((l) => l.startsWith("AGE-SECRET-KEY-"));
}

export async function readIssueLog(
  source: string,
  keyText: string,
  send: typeof fetch = fetch,
  api = ipfsApi(),
) {
  let bytes: Uint8Array;
  const cid = source.match(/^(?:ipfs:\/\/|\/ipfs\/)?([A-Za-z0-9]{46,})$/)?.[1];
  if (cid) {
    const res = await send(api.replace(/\/+$/, "") + "/api/v0/cat?arg=" + cid, {
      method: "POST",
      signal: AbortSignal.timeout(120000),
    });
    if (!res.ok)
      throw new Error(
        `The IPFS node at ${api} cannot fetch ${cid} (HTTP ${res.status}); the miner's node may be offline`,
      );
    bytes = new Uint8Array(await res.arrayBuffer());
  } else {
    bytes = new Uint8Array(await readFile(source));
  }
  const ids = identitiesIn(keyText);
  if (!ids.length) throw new Error("The key file holds no AGE-SECRET-KEY");
  const d = new Decrypter();
  for (const id of ids) d.addIdentity(id);
  return d.decrypt(bytes, "text");
}

if (import.meta.main) {
  const args = process.argv.slice(2);
  const k = args.indexOf("--key");
  const keyPath =
    (k >= 0 ? args.splice(k, 2)[1] : undefined) ??
    process.env.AGE_IDENTITY_FILE ??
    join(homedir(), ".age", "elephant-team-logs.key");
  const [source] = args;
  if (!source) {
    console.error("Usage: npm run issue-log -- ipfs://<cid> [--key <file>]");
    process.exit(2);
  }
  try {
    process.stdout.write(
      await readIssueLog(source, await readFile(keyPath, "utf8")),
    );
  } catch (e) {
    console.error(String(e instanceof Error ? e.message : e));
    process.exit(1);
  }
}
