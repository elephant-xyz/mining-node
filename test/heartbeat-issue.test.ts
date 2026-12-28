import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  classify,
  detailOf,
  issueLogs,
  needsLog,
  pickIssue,
  logTail,
} from "../src/heartbeat-issue.ts";
import { redact } from "../src/redact.ts";
import { readIssueLog } from "../src/issue-log-cli.ts";
import { HEARTBEAT_URL, heartbeats } from "../src/heartbeat.ts";
import { countyDbs } from "../src/county-db.ts";
import type { Config } from "../src/config.ts";
import { runningVersion } from "../src/updates.ts";

test("classify reads an error in the light of its stage", () => {
  const cases: [string, Parameters<typeof classify>[1], string][] = [
    ["GET https://x.example/a returned HTTP 403", "prepare", "SOURCE_BLOCKED"],
    ["Sorry, you have been blocked", "prepare", "SOURCE_BLOCKED"],
    ["HTTP 429 Too Many Requests", "prepare", "SOURCE_RATE_LIMITED"],
    ["Just a moment... cf-chl", "prepare", "SOURCE_CHALLENGE"],
    ["fetch failed: ETIMEDOUT", "prepare", "SOURCE_UNAVAILABLE"],
    ["HTTP 502 Bad Gateway", "prepare", "SOURCE_UNAVAILABLE"],
    ["401 Unauthorized", "prepare", "SOURCE_AUTH_REQUIRED"],
    ["rows 98 != portal_total 100", "prepare", "SOURCE_COUNT_MISMATCH"],
    ["Cannot read properties of undefined", "prepare", "UNKNOWN"],
    ["ENOSPC: no space left on device", "transform", "DISK_FULL"],
    ["JavaScript heap out of memory", "prepare", "RESOURCE_EXHAUSTED"],
    [
      "The local IPFS node at http://127.0.0.1:5001 is not available",
      "upload",
      "IPFS_UNAVAILABLE",
    ],
    ["schema validation failed for loan", "transform", "VALIDATION_FAILED"],
    ["handler threw", "transform", "TRANSFORM_FAILED"],
    ["creating the Atlas pull request failed", "publish", "ATLAS_PR_FAILED"],
    ["Atlas verification failed: rejected", "publish", "ATLAS_REJECTED"],
    ["upload of the car failed: ECONNRESET", "upload", "UPLOAD_FAILED"],
    ["hash failed", "upload", "HASH_FAILED"],
    ["something odd", "publish", "UNKNOWN"],
    ["plan error: missing manifest", "node", "CONFIG_MISSING"],
  ];
  for (const [text, stage, issue] of cases)
    assert.equal(classify(text, stage), issue, text);
});

test("redact strips tokens, credentials, other IPs and home paths", () => {
  const out = redact(
    [
      "token ghp_" + "a".repeat(36) + " and github_pat_" + "b".repeat(30),
      "Authorization: Bearer abc.def",
      "ATLAS_GITHUB_TOKEN=sekret secret_token=abc api_key: k1",
      "https://user:pass@proxy.example:8080/x?token=t1&sig=s1&keep=1",
      "from 203.0.113.7 to 198.51.100.4 via 127.0.0.1",
      "/Users/saman/.local/share/elephant-miner/logs/x.log",
      "AGE-SECRET-KEY-1ABCDEF",
    ].join("\n"),
    "203.0.113.7",
  );
  for (const secret of [
    "ghp_",
    "github_pat_",
    "abc.def",
    "sekret",
    "=abc",
    "k1",
    "user:pass",
    "t1",
    "s1",
    "198.51.100.4",
    "saman",
    "AGE-SECRET-KEY",
  ])
    assert.ok(!out.includes(secret), secret + " leaked:\n" + out);
  assert.ok(out.includes("203.0.113.7"), "the miner's own IP stays");
  assert.ok(out.includes("127.0.0.1"));
  assert.ok(out.includes("keep=1"));
  assert.ok(out.includes("~/.local/share/elephant-miner"));
});

test("detailOf gives one redacted line of at most 500 characters", () => {
  assert.equal(detailOf("\n  first line\nsecond"), "first line");
  assert.equal(detailOf("x".repeat(600))!.length, 500);
  assert.equal(detailOf("   \n"), undefined);
  assert.equal(detailOf("failed at /Users/saman/x"), "failed at ~/x");
});

test("pickIssue takes the earliest BLOCKED stage with a reason, then a stage default", () => {
  const stages = {
    prepare: { status: "COMPLETED" },
    transform: { status: "BLOCKED" },
    upload: { status: "BLOCKED" },
  };
  assert.deepEqual(
    pickIssue(stages, { upload: { text: "upload failed: ECONNRESET" } }),
    {
      issue: "UPLOAD_FAILED",
      detail: "upload failed: ECONNRESET",
      stage: "upload",
      text: "upload failed: ECONNRESET",
    },
  );
  assert.equal(pickIssue(stages, {}).issue, "TRANSFORM_FAILED");
  assert.equal(
    pickIssue(undefined, { node: { issue: "DISK_FULL" } }).detail,
    "The node is short of disk space",
  );
  assert.equal(pickIssue(undefined, {}).issue, "UNKNOWN");
  assert.equal(needsLog("SOURCE_BLOCKED"), false);
  assert.equal(needsLog("UNKNOWN"), true);
});

test("logTail drops Restate's INFO lines and keeps the node's messages", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "log-tail-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const path = join(dir, "node.log");
  await writeFile(
    path,
    [
      "[restate][2026-12-23T22:02:15.308Z][HarvestFleet/n/status][inv_1] INFO: Starting invocation.",
      "[restate] WARN: [local-cli] private diagnostic",
      "york-sc: 0003.zip failed: transform: Missing York property address",
      "[restate][2026-12-23T22:02:15.308Z][HarvestFleet/n/status][inv_1] INFO: Invocation completed successfully.",
      "[restate][2026-12-23T22:02:16.000Z][SharedPublisher/45091~county/run][inv_2] WARN: Error, retrying in 2s",
      "[restate][2026-12-23T22:02:16.000Z] WARN: Accepting requests without validating request signatures",
      "",
    ].join("\n"),
  );
  assert.equal(
    await logTail(path),
    [
      "york-sc: 0003.zip failed: transform: Missing York property address",
      "[restate][2026-12-23T22:02:16.000Z][SharedPublisher/45091~county/run][inv_2] WARN: Error, retrying in 2s",
      "[restate][2026-12-23T22:02:16.000Z] WARN: Accepting requests without validating request signatures",
      "",
    ].join("\n"),
  );
});

test("issueLogs adds the redacted log to Kubo as plain text once, reuses it, and unpins it later", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "issue-logs-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const calls: { url: string; body?: Blob }[] = [];
  let clock = Date.parse("2026-12-23T00:00:00Z");
  const send = (async (url: string, init: RequestInit) => {
    const form = init.body instanceof FormData ? init.body : undefined;
    calls.push({ url, body: form?.get("file") as Blob | undefined });
    if (url.includes("/api/v0/add"))
      return Response.json({ Name: "issue-log.txt", Hash: "bafyTESTcid1" });
    return Response.json({});
  }) as typeof fetch;
  const logs = issueLogs({
    api: "http://127.0.0.1:5001",
    send,
    statePath: join(dir, "issue-logs.json"),
    tail: async () => "line ATLAS_GITHUB_TOKEN=sekret from 198.51.100.4",
    now: () => clock,
  });
  const uri = await logs.uri(
    "dallas\0mortgage\0UNKNOWN\0x",
    "header",
    "203.0.113.7",
  );
  assert.equal(uri, "ipfs://bafyTESTcid1");
  const add = calls.find((c) => c.url.includes("/api/v0/add"))!;
  assert.match(add.url, /cid-version=1/);
  assert.match(add.url, /pin=true/);
  const plain = await add.body!.text();
  assert.match(plain, /^header\n\n--- node log \(tail\) ---\n/);
  assert.ok(!plain.includes("sekret") && !plain.includes("198.51.100.4"));

  // The same issue gives the same log without another add.
  assert.equal(
    await logs.uri("dallas\0mortgage\0UNKNOWN\0x", "header"),
    "ipfs://bafyTESTcid1",
  );
  assert.equal(calls.filter((c) => c.url.includes("/api/v0/add")).length, 1);

  // After LOG_DAYS the node unpins it and forgets it.
  clock += 15 * 86400000;
  await logs.prune();
  assert.ok(
    calls.some((c) => c.url.endsWith("/api/v0/pin/rm?arg=bafyTESTcid1")),
  );
});

test("issueLogs sends no log when Kubo refuses", async () => {
  const send = (async () =>
    new Response("down", { status: 500 })) as unknown as typeof fetch;
  const dir = await mkdtemp(join(tmpdir(), "issue-logs-"));
  try {
    const logs = issueLogs({
      send,
      statePath: join(dir, "s.json"),
      tail: async () => "",
    });
    assert.equal(await logs.uri("k", "h"), undefined);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

const publishing = {
  enabled: true,
  owner: "studio",
  generation: 1,
  state: "TX",
  fips: "48113",
  dataGroup: "Mortgage",
  site: "dallas",
  hosts: ["dallas.tx.publicsearch.us"],
  docTypes: ["MTG"],
  backfill: { startFrom: "2026-12-01", through: "2026-01-01", pass: "initial" },
  publish: { enabled: true, dryRun: false },
} as unknown as Config["counties"][string];

function setup(
  heartbeatStatus: (body: { input: Record<string, unknown> }) => number,
) {
  const cfg = {
    nodeId: "studio",
    heartbeat: { ipAddress: "203.0.113.7", intervalMs: 60000 },
    counties: { dallas: publishing },
  } as unknown as Config;
  const posted: Record<string, unknown>[] = [];
  const send = (async (url: string, init: RequestInit) => {
    if (url.startsWith("http://ingress")) {
      const json = url.includes("/HarvestFleet/")
        ? { counties: { dallas: "running" } }
        : url.includes("/HarvestCounty/")
          ? { cursor: "2026-06-30" }
          : url.includes("/MortgagePublisher/")
            ? {
                stage: "failed",
                error: "Cannot read properties of undefined (reading 'loan')",
                failingSince: Date.now(),
                cliVersion: "2.4.1",
                counts: { documents: 12, built: 10, loans: 10, uploaded: 4 },
              }
            : { delayed: 0, recent: 0, history: 3, recovery: 0 };
      return Response.json(json);
    }
    assert.equal(url, HEARTBEAT_URL);
    const body = JSON.parse(String(init.body));
    posted.push(body.input);
    return new Response("{}", { status: heartbeatStatus(body) });
  }) as typeof fetch;
  const uris: string[] = [];
  const logs = {
    prune: async () => {},
    uri: async (key: string) => {
      uris.push(key);
      return "ipfs://bafyLOG";
    },
  };
  const beat = heartbeats(
    "http://ingress",
    async () => cfg,
    countyDbs("unused"),
    send,
    undefined,
    undefined,
    undefined,
    undefined,
    logs,
  );
  return { beat, posted, uris };
}

test("a BLOCKED beat carries the issue, the versions and the log URI", async () => {
  const { beat, posted, uris } = setup(() => 200);
  const [result] = await beat();
  assert.equal(result.status, "BLOCKED");
  const input = posted[0];
  assert.equal(input.node_version, runningVersion);
  assert.equal(input.cli_version, "2.4.1");
  assert.equal(input.issue, "UNKNOWN");
  assert.equal(
    input.issue_detail,
    "Cannot read properties of undefined (reading 'loan')",
  );
  assert.equal(input.issue_log_uri, "ipfs://bafyLOG");
  assert.equal(uris.length, 1);
});

test("until heartbeat-ingest takes the new fields, a 400 resends the old format and keeps to it", async () => {
  const { beat, posted } = setup((body) =>
    "node_version" in body.input ? 400 : 200,
  );
  const [first] = await beat();
  assert.equal(first.http, 200);
  // Heartbeat v2, then the model#156 format, then the format before it.
  assert.equal(posted.length, 3);
  assert.equal(posted[0].node_id, "studio");
  assert.equal(posted[1].node_version, runningVersion);
  assert.ok(!("node_id" in posted[1]));
  for (const f of [
    "issue",
    "issue_detail",
    "issue_log_uri",
    "node_version",
    "cli_version",
    "node_id",
    "issue_severity",
    "issue_since",
  ])
    assert.ok(!(f in posted[2]), f + " was resent");
  assert.equal(posted[2].status, "BLOCKED");
  // The next beat goes out in the old format straight away.
  await beat();
  assert.equal(posted.length, 4);
  assert.ok(!("node_version" in posted[3]));
});

test("until heartbeat-ingest takes the v2 fields, a 400 resends without them and keeps to it", async () => {
  const { beat, posted } = setup((body) =>
    "node_id" in body.input ? 400 : 200,
  );
  const [first] = await beat();
  assert.equal(first.http, 200);
  assert.equal(posted.length, 2);
  assert.equal(posted[0].issue_severity, "STOP");
  assert.equal(typeof posted[0].issue_since, "string");
  for (const f of ["node_id", "issue_severity", "issue_since"])
    assert.ok(!(f in posted[1]), f + " was resent");
  // The model#156 fields stay.
  assert.equal(posted[1].node_version, runningVersion);
  assert.equal(posted[1].issue, "UNKNOWN");
  await beat();
  assert.equal(posted.length, 3);
  assert.ok(!("node_id" in posted[2]));
  assert.equal(posted[2].node_version, runningVersion);
});

test("a BLOCKED beat keeps the time its issue was first sent", async () => {
  const { beat, posted } = setup(() => 200);
  await beat();
  await new Promise((r) => setTimeout(r, 5));
  await beat();
  assert.equal(posted[0].issue_since, posted[1].issue_since);
});

test("issue-log reads an ipfs:// log through Kubo", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "issue-log-cli-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  let stored = "";
  const cid = "bafkrei" + "a".repeat(52);
  const send = (async (url: string, init: RequestInit) => {
    if (url.includes("/api/v0/add")) {
      stored = await ((init.body as FormData).get("file") as Blob).text();
      return Response.json({ Hash: cid });
    }
    if (url.endsWith("/api/v0/cat?arg=" + cid)) return new Response(stored);
    return new Response("not found", { status: 404 });
  }) as typeof fetch;
  const uri = await issueLogs({
    api: "http://kubo",
    send,
    statePath: join(dir, "s.json"),
    tail: async () => "tail line",
  }).uri("k", "header");
  assert.equal(uri, "ipfs://" + cid);
  const text = await readIssueLog(uri!, send, "http://kubo");
  assert.match(text, /^header\n\n--- node log \(tail\) ---\ntail line/);
  await assert.rejects(
    readIssueLog("ipfs://bafkrei" + "b".repeat(52), send, "http://kubo"),
    /cannot fetch/,
  );
  await assert.rejects(
    readIssueLog("not a cid", send, "http://kubo"),
    /ipfs:\/\//,
  );
});
