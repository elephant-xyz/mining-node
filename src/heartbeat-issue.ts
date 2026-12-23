// Why a heartbeat is BLOCKED, and where its log is (Elephant lexicon
// mining_has_status: issue, issue_detail, issue_log_uri; prismteam-ai/model#156).
//
// The issue is one of the lexicon's mining_issue values and describes the
// earliest stage that is BLOCKED. For issues a person cannot act on from one
// line, the node attaches a log: redacted, encrypted for the team's age key,
// and added to the node's own IPFS node. Only the CID leaves the machine. The
// log is temporary diagnostics: it stays on this node and is unpinned after
// LOG_DAYS, and nobody else pins it.

import { readFile, writeFile, mkdir, open } from "node:fs/promises";
import { dirname } from "node:path";
import { Encrypter } from "age-encryption";
import { ipfsApi } from "./ipfs.ts";

export const ISSUES = [
  "SOURCE_BLOCKED",
  "SOURCE_CHALLENGE",
  "SOURCE_RATE_LIMITED",
  "SOURCE_UNAVAILABLE",
  "SOURCE_AUTH_REQUIRED",
  "SOURCE_COUNT_MISMATCH",
  "SOURCE_FORMAT_CHANGED",
  "SOURCE_NO_DATA",
  "TRANSFORM_FAILED",
  "VALIDATION_FAILED",
  "HASH_FAILED",
  "IPFS_UNAVAILABLE",
  "UPLOAD_FAILED",
  "ATLAS_PR_FAILED",
  "ATLAS_REJECTED",
  "CONFIG_MISSING",
  "HOST_NOT_CONSENTED",
  "NODE_OUTDATED",
  "DISK_FULL",
  "RESOURCE_EXHAUSTED",
  "UNKNOWN",
] as const;
export type Issue = (typeof ISSUES)[number];

export const STAGES = ["prepare", "transform", "upload", "publish"] as const;
export type IssueStage = (typeof STAGES)[number];

/** What a beat builder knows about why a stage, or the whole node, is held. */
// `as` reads the text as another stage's error: one publisher error covers
// the transform, upload and publish stages it drives.
export type Reason = { issue?: Issue; text?: string; as?: IssueStage };
export type Reasons = Partial<Record<IssueStage | "node", Reason>>;

/** Issues a one-line detail explains well enough: no log for these. */
const SELF_EXPLAINED = new Set<Issue>([
  "SOURCE_BLOCKED",
  "SOURCE_CHALLENGE",
  "SOURCE_RATE_LIMITED",
  "SOURCE_AUTH_REQUIRED",
  "IPFS_UNAVAILABLE",
  "CONFIG_MISSING",
  "HOST_NOT_CONSENTED",
  "NODE_OUTDATED",
  "DISK_FULL",
]);
export const needsLog = (issue: Issue) => !SELF_EXPLAINED.has(issue);

const has = (text: string, re: RegExp) => re.test(text);

/** The issue an error message points to, read in the light of its stage. */
export function classify(text: string, stage: IssueStage | "node"): Issue {
  if (has(text, /ENOSPC|no space left|disk[- ]pressure/i)) return "DISK_FULL";
  if (has(text, /ENOMEM|out of memory|heap limit/i))
    return "RESOURCE_EXHAUSTED";
  if (has(text, /local IPFS node|IPFS node .*not available|kubo/i))
    return "IPFS_UNAVAILABLE";
  if (has(text, /^(plan|config) error|owner mismatch|assignment error/i))
    return "CONFIG_MISSING";
  if (stage === "upload" || stage === "publish") {
    if (has(text, /validat/i)) return "VALIDATION_FAILED";
    if (has(text, /atlas|pull request|\bPR\b/i))
      return has(text, /reject|refus|verification failed/i)
        ? "ATLAS_REJECTED"
        : "ATLAS_PR_FAILED";
    if (has(text, /upload|ipfs|filebase|ETIMEDOUT|ECONNRESET|\b5\d\d\b/i))
      return "UPLOAD_FAILED";
    if (has(text, /\bhash/i) || has(text, /\bCAR\b/)) return "HASH_FAILED";
    if (has(text, /transform/i)) return "TRANSFORM_FAILED";
    return "UNKNOWN";
  }
  if (stage === "transform") {
    if (has(text, /validat/i)) return "VALIDATION_FAILED";
    if (has(text, /\bhash/i)) return "HASH_FAILED";
    return "TRANSFORM_FAILED";
  }
  if (has(text, /captcha|challenge|cf-chl|just a moment/i))
    return "SOURCE_CHALLENGE";
  if (has(text, /\b429\b|too many requests|rate.?limit/i))
    return "SOURCE_RATE_LIMITED";
  if (has(text, /\b403\b|forbidden|access denied|have been blocked/i))
    return "SOURCE_BLOCKED";
  if (has(text, /\b401\b|unauthori[sz]ed|log ?in required|sign ?in/i))
    return "SOURCE_AUTH_REQUIRED";
  if (has(text, /portal.?total|count mismatch|truncated/i))
    return "SOURCE_COUNT_MISMATCH";
  if (has(text, /consent/i)) return "HOST_NOT_CONSENTED";
  if (
    has(
      text,
      /\b5\d\d\b|ETIMEDOUT|ECONNRESET|ECONNREFUSED|ENOTFOUND|EAI_AGAIN|timed? ?out|socket hang up|fetch failed/i,
    )
  )
    return "SOURCE_UNAVAILABLE";
  if (has(text, /no (rows|records|data)|empty (response|result)/i))
    return "SOURCE_NO_DATA";
  if (has(text, /unexpected (token|shape|format)|selector|not found in page/i))
    return "SOURCE_FORMAT_CHANGED";
  if (has(text, /transform/i)) return "TRANSFORM_FAILED";
  if (has(text, /validat/i)) return "VALIDATION_FAILED";
  return "UNKNOWN";
}

const IPV4 =
  /\b(?:(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)\.){3}(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)\b/g;

/** Strip what must never leave the machine: tokens, credentials, other IPs, home paths. */
export function redact(text: string, ownIp?: string) {
  return text
    .replace(
      /\b(gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})\b/g,
      "[token]",
    )
    .replace(
      /\b(authorization|proxy-authorization|cookie|set-cookie)\b(\s*[:=]\s*)[^\n]*/gi,
      "$1$2[redacted]",
    )
    .replace(/\bBearer\s+[A-Za-z0-9._~+/=-]+/g, "Bearer [redacted]")
    .replace(
      /\b([A-Za-z0-9_-]*(?:token|secret|password|passwd|api_?key|access_?key|private_?key|credential)[A-Za-z0-9_-]*)(\s*[=:]\s*)[^\s&"',;]+/gi,
      "$1$2[redacted]",
    )
    .replace(/([a-z][a-z0-9+.-]*:\/\/)[^\s/:@]+:[^\s/@]+@/gi, "$1[redacted]@")
    .replace(
      /([?&](?:token|key|sig|signature|access_token|api_?key|password|X-Amz-[A-Za-z-]+)=)[^&\s"']+/gi,
      "$1[redacted]",
    )
    .replace(/AGE-SECRET-KEY-[0-9A-Z]+/g, "[redacted]")
    .replace(/\/(?:Users|home)\/[^/\s"']+/g, "~")
    .replace(IPV4, (ip) =>
      ip === ownIp || ip.startsWith("127.") ? ip : "[ip]",
    );
}

/** One line for a person: the first non-empty line, redacted, at most 500 characters. */
export function detailOf(text: string, ownIp?: string) {
  const line = redact(text, ownIp)
    .split("\n")
    .map((l) => l.trim())
    .find(Boolean);
  if (!line) return undefined;
  return line.length > 500 ? line.slice(0, 499) + "…" : line;
}

const FIXED_DETAIL: Partial<Record<Issue, string>> = {
  SOURCE_CHALLENGE:
    "The site answered with a challenge; waiting for it to clear",
  SOURCE_RATE_LIMITED: "Waiting out the site's request pacing",
  DISK_FULL: "The node is short of disk space",
};

/** The issue for a BLOCKED beat: the earliest held stage that has a reason, else the node's. */
// A BLOCKED stage with nothing more to say about why.
const STAGE_DEFAULT: Record<IssueStage, Issue> = {
  prepare: "UNKNOWN",
  transform: "TRANSFORM_FAILED",
  upload: "UPLOAD_FAILED",
  publish: "UNKNOWN",
};

export function pickIssue(
  stages: Partial<Record<IssueStage, { status: string }>> | undefined,
  reasons: Reasons,
  ownIp?: string,
): {
  issue: Issue;
  detail?: string;
  stage: IssueStage | "node";
  text?: string;
} {
  const blocked = STAGES.filter((s) => stages?.[s]?.status === "BLOCKED");
  const stage: IssueStage | "node" =
    blocked.find((s) => reasons[s]) ??
    (reasons.node
      ? "node"
      : (blocked[0] ?? STAGES.find((s) => reasons[s]) ?? "node"));
  const reason = reasons[stage] ?? {};
  const issue =
    reason.issue ??
    (reason.text
      ? classify(reason.text, reason.as ?? stage)
      : stage === "node"
        ? "UNKNOWN"
        : STAGE_DEFAULT[stage]);
  const detail = reason.text
    ? detailOf(reason.text, ownIp)
    : FIXED_DETAIL[issue];
  return {
    issue,
    ...(detail && { detail }),
    stage,
    ...(reason.text && { text: reason.text }),
  };
}

// The team's age public key (age1…) that issue logs are encrypted for. Only
// the team's private key can read them. Until it is set here, or in the
// config's heartbeat.logRecipient, heartbeats carry no log.
export const TEAM_LOG_RECIPIENT: string | undefined = undefined;

export const LOG_DAYS = 14;
const LOG_TAIL_BYTES = 512 * 1024;
const LOG_TAIL_LINES = 2000;

/** The last part of the node's own log, as launchd writes it in the working directory. */
export async function logTail(path = "logs/xyz.elephant.miner.node.log") {
  let file;
  try {
    file = await open(path, "r");
    const { size } = await file.stat();
    const start = Math.max(0, size - LOG_TAIL_BYTES);
    const buf = Buffer.alloc(size - start);
    await file.read(buf, 0, buf.length, start);
    const lines = buf.toString("utf8").split("\n");
    if (start > 0) lines.shift(); // a partial first line
    return lines.slice(-LOG_TAIL_LINES).join("\n");
  } catch {
    return "";
  } finally {
    await file?.close();
  }
}

type Entry = { cid: string; at: number };
type Store = Record<string, Entry>;

export type IssueLogOptions = {
  /** The team's age public key (age1…). Without one, no log is sent. */
  recipient?: string;
  api?: string;
  send?: typeof fetch;
  statePath?: string;
  tail?: () => Promise<string>;
  now?: () => number;
};

/**
 * Adds an issue's log to the node's own IPFS node once, and gives the same
 * ipfs:// URI for as long as the same issue lasts. Never throws: a log that
 * cannot be made, encrypted or added is simply left out of the heartbeat.
 */
export function issueLogs(o: IssueLogOptions = {}) {
  const send = o.send ?? fetch;
  const now = o.now ?? Date.now;
  const statePath = o.statePath ?? "data/issue-logs.json";
  const tail = o.tail ?? (() => logTail());
  let store: Store | undefined;

  async function load() {
    if (store) return store;
    try {
      store = JSON.parse(await readFile(statePath, "utf8")) as Store;
    } catch {
      store = {};
    }
    return store;
  }
  async function save() {
    try {
      await mkdir(dirname(statePath), { recursive: true });
      await writeFile(statePath, JSON.stringify(store));
    } catch (e) {
      console.warn("Cannot save the issue log index:", String(e));
    }
  }
  const api = () => (o.api ?? ipfsApi()).replace(/\/+$/, "");

  /** Unpin logs older than LOG_DAYS. */
  async function prune() {
    const s = await load();
    const cutoff = now() - LOG_DAYS * 86400000;
    let changed = false;
    for (const [key, entry] of Object.entries(s)) {
      if (entry.at >= cutoff) continue;
      try {
        await send(api() + "/api/v0/pin/rm?arg=" + entry.cid, {
          method: "POST",
          signal: AbortSignal.timeout(10000),
        });
      } catch {
        continue; // try again next time
      }
      delete s[key];
      changed = true;
    }
    if (changed) await save();
  }

  return {
    prune,
    /**
     * The ipfs:// URI of the log for this issue. `key` names the county,
     * group and issue; a changed key (a new issue or message) makes a new log.
     */
    async uri(key: string, header: string, ownIp?: string) {
      if (!o.recipient) return undefined;
      const s = await load();
      const known = s[key];
      if (known) return "ipfs://" + known.cid;
      try {
        const body = redact(
          header + "\n\n--- node log (tail) ---\n" + (await tail()),
          ownIp,
        );
        const e = new Encrypter();
        e.addRecipient(o.recipient);
        const encrypted = await e.encrypt(body);
        const form = new FormData();
        form.append(
          "file",
          new Blob([new Uint8Array(encrypted)]),
          "issue-log.age",
        );
        const res = await send(
          api() + "/api/v0/add?cid-version=1&pin=true&quieter=true",
          {
            method: "POST",
            body: form,
            signal: AbortSignal.timeout(30000),
          },
        );
        if (!res.ok) return undefined;
        const { Hash } = (await res.json()) as { Hash?: unknown };
        if (typeof Hash !== "string" || !/^[A-Za-z0-9]+$/.test(Hash))
          return undefined;
        s[key] = { cid: Hash, at: now() };
        await save();
        return "ipfs://" + Hash;
      } catch (e) {
        console.warn("Cannot add the issue log to IPFS:", String(e));
        return undefined;
      }
    },
  };
}
