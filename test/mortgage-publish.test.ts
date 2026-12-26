import { test } from "node:test";
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import {
  mkdir,
  mkdtemp,
  readFile,
  readdir,
  rm,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { basename, join } from "node:path";
import * as r from "@restatedev/restate-sdk";
import AdmZip from "adm-zip";
import {
  Blocked,
  buildLoans,
  collectDocuments,
  elephantCli,
  finish,
  groupKey,
  githubAtlas,
  loadMortgagePackage,
  lock,
  plan,
  pullRequest,
  type CountyPage,
  type Options,
} from "../src/mortgage-publish.ts";
import {
  mortgagePublisher,
  type PublishCounty,
  type PublisherStatus,
} from "../src/mortgage-publisher.ts";
import { NO_ROOM, noRoom } from "./shared-input-harness.ts";
import { fakeArchive, fakeCli, fakePackage, pdf } from "./fake-publish.ts";

async function setup(fail: string[] = []) {
  const root = await mkdtemp(join(tmpdir(), "publish-"));
  const store = fakeArchive();
  const source = await fakePackage(join(root, "pkg"));
  const work = join(root, "duval");
  const mortgage = await loadMortgagePackage(source, work);
  const { cli, calls } = fakeCli(fail);
  const o: Options = {
    state: "FL",
    county: "duval",
    dataGroup: "Mortgage",
    fips: "12031",
    work,
    store,
    mortgage,
    cli,
  };
  return { root, store, source, o, calls };
}
const testCli = async () => ({
  version: "2.3.0",
  binary: "/fake/elephant-cli",
  sha256: "a".repeat(64),
});
const noPage = { page: async () => null };
// Every step in one go, as the node runs them as separate durable steps.
async function publishAll(o: Parameters<typeof finish>[0]) {
  await plan(o);
  await buildLoans(o);
  return finish(o);
}

test("documents with a PDF are collected; a page set without its merged PDF is held", async () => {
  const { docs, held } = await collectDocuments(fakeArchive(), "FL", "duval");
  assert.deepEqual(
    docs.map((d) => [d.key, d.pdf.key.split("/").at(-1), d.printedParcel]),
    [
      ["2020-2020000001", "document.pdf", null],
      ["2021-2021000002", "document.pdf", "1734090110R"],
      ["2022-2022000003", "document.pdf", null],
    ],
  );
  assert.deepEqual(held, [
    { key: "2022-2022000004", reason: "no PDF (page set not merged yet)" },
  ]);
  // A failed read stops the plan instead of leaving the document out.
  const flaky = fakeArchive();
  const get = flaky.get;
  flaky.get = async (key) => {
    if (key.endsWith("2020000001/index.json")) throw Error("SlowDown");
    return get(key);
  };
  await assert.rejects(collectDocuments(flaky, "FL", "duval"), /SlowDown/);
});

test("a dry run transforms and validates each loan, then hashes, validates and exports one county CAR", async (t) => {
  const { root, o, calls } = await setup();
  t.after(() => rm(root, { recursive: true, force: true }));
  const result = await publishAll({
    ...o,
    repo: "elephant-xyz/atlas",
    dryRun: true,
    atlas: noPage,
  });
  assert.equal(result.outcome, "dry-run");
  assert.deepEqual(
    calls.map((c) => c.args[0]),
    [
      "transform",
      "validate",
      "transform",
      "validate",
      "transform",
      "validate",
      "hash",
      "validate",
      "export-tables",
    ],
  );
  const hashCall = calls.find((c) => c.args[0] === "hash")!;
  assert.ok(hashCall.args.includes("--no-output-zip"));
  assert.ok(!hashCall.args.includes("--output-zip"));
  // Only the document whose clerk index has a parcel and address gets a Seed.
  const [first, , second] = calls;
  assert.equal(first.input!["captures/document.pdf"], pdf(1).toString());
  assert.equal(first.timeoutMs, 300000);
  assert.equal(first.input!["parcel.json"], undefined);
  assert.deepEqual(JSON.parse(second.input!["parcel.json"]), {
    parcel_identifier: "1734090110R",
  });
  assert.deepEqual(JSON.parse(second.input!["address.json"]), {
    unnormalized_address: "1 MAIN ST, JACKSONVILLE FL",
  });
  assert.deepEqual(JSON.parse(first.input!["captures/receipt.json"]), {
    fips: "12031",
    loans: [
      {
        instrumentNumber: "2020000001",
        requestIdentifier: "duval-or:2020000001",
        recordDate: "2020-02-26",
        state: "FL",
        county: "duval",
        sourceUrl: "https://or.duvalclerk.com/doc/2020000001",
        document: "document",
      },
    ],
  });
  assert.deepEqual(JSON.parse(first.input!["captures.json"]).captures, [
    { name: "document", path: "captures/document.pdf" },
    { name: "receipt", path: "captures/receipt.json" },
  ]);
  const transformArgs = first.args;
  for (const flag of [
    "--data-group",
    "--embed-captures",
    "--transform-zip",
    "--input-zip",
    "--output-zip",
  ])
    assert.ok(transformArgs.includes(flag), flag);
  assert.equal(
    transformArgs[transformArgs.indexOf("--data-group") + 1],
    "Mortgage",
  );
  assert.equal(
    transformArgs[transformArgs.indexOf("--transform-zip") + 1],
    o.mortgage.transformZip,
  );
  assert.equal(
    createHash("sha256")
      .update(await readFile(o.mortgage.transformZip))
      .digest("hex"),
    o.mortgage.sha256,
  );
  // Every loan goes into one county CAR.
  assert.deepEqual(await readdir(join(o.work, "county")), [
    "2020-2020000001.zip",
    "2021-2021000002.zip",
    "2022-2022000003.zip",
  ]);
  const seedless = new AdmZip(join(o.work, "county", "2020-2020000001.zip"));
  assert.equal(seedless.getEntry("data/seed.json"), null);
  const seeded = new AdmZip(join(o.work, "county", "2021-2021000002.zip"));
  assert.deepEqual(JSON.parse(seeded.readAsText("data/seed.json")), {
    label: "Seed",
    relationships: { address_has_parcel: { "/": "./address_has_parcel.json" } },
  });
  assert.deepEqual(
    JSON.parse(seeded.readAsText("data/address_has_parcel.json")),
    {
      from: { "/": "./address.json" },
      to: { "/": "./parcel.json" },
    },
  );
  assert.ok("summary" in result && result.summary);
  assert.deepEqual(
    { ...result.summary, completion: undefined },
    {
      documents: 3,
      loans: 3,
      seeded: 1,
      seedless: 2,
      held: 1,
      failed: 0,
      failures: {},
      completion: undefined,
    },
  );
  assert.deepEqual(result.summary.completion, {
    lender_name: 1,
  });
  const pr = await readFile(join(o.work, "out", "pr.md"), "utf8");
  assert.match(pr, /3 loans/);
  assert.match(pr, /Dry run/);
});

test("a loan that fails validation stays out of the county hash and is not retried", async (t) => {
  const { root, o, calls } = await setup();
  t.after(() => rm(root, { recursive: true, force: true }));
  const result = await publishAll({
    ...o,
    cli: async (args) => {
      if (args[0] === "validate" && args[1].includes("2021-2021000002/"))
        return { ok: false, report: { valid: false, error_count: 1 } };
      return o.cli(args);
    },
    repo: "elephant-xyz/atlas",
    dryRun: true,
    atlas: noPage,
  });
  assert.equal(result.summary.failed, 1);
  assert.deepEqual(result.keys, ["2020-2020000001", "2022-2022000003"]);
  assert.deepEqual(
    await readdir(join(o.work, "county")),
    result.keys.map((key) => key + ".zip"),
  );
  const before = calls.length;
  assert.deepEqual(await buildLoans(o), {
    built: 0,
    pending: 0,
    ok: 2,
    failed: 1,
  });
  assert.equal(calls.length, before);
});

test("a new CLI rebuilds unchanged documents and an older run cannot mix releases", async (t) => {
  const { root, o } = await setup();
  t.after(() => rm(root, { recursive: true, force: true }));
  const first = { ...o, cliSha256: "a".repeat(64) };
  const next = { ...o, cliSha256: "b".repeat(64) };
  const previous = await plan(first);
  assert.equal((await buildLoans(first)).built, 3);
  assert.equal((await buildLoans(first)).built, 0);
  assert.notEqual((await plan(next)).docSetHash, previous.docSetHash);
  await assert.rejects(buildLoans(first), /changed the elephant-cli version/);
  assert.equal((await buildLoans(next)).built, 3);
  await assert.rejects(
    finish({
      ...first,
      repo: "elephant-xyz/atlas",
      dryRun: true,
      atlas: noPage,
    }),
    /changed the elephant-cli version/,
  );
});

test("a restart resumes: built loans are kept, failed loans wait for a new input", async (t) => {
  const { root, o, calls, store } = await setup(["2021000002"]);
  t.after(() => rm(root, { recursive: true, force: true }));
  await plan(o);
  // A CLI that cannot run fails the batch and keeps nothing.
  await assert.rejects(
    buildLoans({
      ...o,
      cli: async () => {
        throw Error("elephant-cli transform could not run: ENOENT");
      },
    }),
    /could not run/,
  );
  assert.deepEqual(await buildLoans(o, 1), {
    built: 1,
    pending: 2,
    ok: 1,
    failed: 0,
  });
  assert.deepEqual(await buildLoans(o), {
    built: 2,
    pending: 0,
    ok: 2,
    failed: 1,
  });
  assert.equal(calls.length, 5);
  await plan(o);
  assert.deepEqual(await buildLoans(o), {
    built: 0,
    pending: 0,
    ok: 2,
    failed: 1,
  });
  assert.equal(calls.length, 5);
  // A new PDF for the failed loan changes its input: it is built again.
  const base = "documents/FL/duval/2021/2021000002/";
  const bytes = Buffer.from("%PDF-1.4\n% fixed\n%%EOF\n");
  const manifest = JSON.parse(store.files.get(base + "index.json")!.toString());
  manifest.files[0].sha256 = createHash("sha256").update(bytes).digest("hex");
  store.put(base + "document.pdf", bytes);
  store.put(base + "index.json", manifest);
  await plan(o);
  assert.equal((await buildLoans(o)).built, 1);
  assert.equal(calls.length, 6);
  const result = await finish({
    ...o,
    repo: "elephant-xyz/atlas",
    dryRun: true,
    atlas: noPage,
  });
  assert.equal(result.summary.failed, 1);
  assert.deepEqual(result.summary.failures, {
    'transform failed: {"ok":false,"error":"ocr failed"}': 1,
  });
});

test("publishing uploads the CAR and tables and proposes the Atlas page with the delta", async (t) => {
  const { root, o, calls } = await setup();
  t.after(() => rm(root, { recursive: true, force: true }));
  const proposals: { content: string; body: string; branch: string }[] = [];
  const page: CountyPage = {
    county: "duval",
    state: "FL",
    fips: "12031",
    groups: {
      county: { cid: "county-group", schema: "s", tables: "t" },
      mortgage: { cid: "old-mortgage", schema: "s", tables: "t" },
    },
  };
  const result = await publishAll({
    ...o,
    repo: "elephant-xyz/atlas",
    dryRun: false,
    last: {
      at: 1,
      cid: "old-mortgage",
      loans: 1,
      keys: ["2020-2020000001", "2019-gone"],
    },
    atlas: {
      page: async () => page,
      propose: async (p) => {
        for (const dir of ["tables", "hashed"])
          await mkdir(join(o.work, "out", dir), { recursive: true });
        proposals.push(p);
        return "https://github.com/elephant-xyz/atlas/pull/1";
      },
    },
  });
  assert.equal(result.outcome, "published");
  assert.ok("pr" in result);
  assert.equal(result.pr, "https://github.com/elephant-xyz/atlas/pull/1");
  assert.deepEqual(
    calls
      .filter((c) => c.args[0] === "upload")
      .map((c) => c.args[1].split("/").at(-1)),
    ["duval-mortgage.car", "tables"],
  );
  for (const dir of ["tables", "hashed"])
    assert.equal((await readdir(join(o.work, "out"))).includes(dir), false);
  const [proposal] = proposals;
  assert.equal(proposal.branch, "mining-node/mortgage-fl-duval");
  const proposed = JSON.parse(proposal.content);
  assert.equal(proposed.groups.county.cid, "county-group");
  assert.match(proposed.groups.mortgage.cid, /^county-/);
  assert.match(proposal.body, /\+2 loans \(\+2 added, -1 removed\)/);
  assert.match(proposal.body, /1 with a parcel, 2 Seedless/);
  assert.doesNotMatch(proposal.body, /Dry run/);
});

test("a mortgage group this node did not publish is never replaced unless allowed", async (t) => {
  const { root, o, calls } = await setup();
  t.after(() => rm(root, { recursive: true, force: true }));
  const atlas = {
    page: async () => ({
      county: "duval",
      state: "FL",
      fips: "12031",
      groups: { mortgage: { cid: "someone-else", schema: "s", tables: "t" } },
    }),
  };
  await plan(o);
  await buildLoans(o);
  await assert.rejects(
    finish({ ...o, repo: "elephant-xyz/atlas", dryRun: false, atlas }),
    (e) => e instanceof Blocked && /someone-else/.test(e.message),
  );
  assert.ok(!calls.some((c) => c.args[0] === "hash"));
  // A group this node proposed earlier (merged while a newer PR is open) is ours.
  const ours = await finish({
    ...o,
    repo: "elephant-xyz/atlas",
    dryRun: true,
    last: { at: 1, cid: "newer", loans: 3, cids: ["someone-else", "newer"] },
    atlas,
  });
  assert.doesNotMatch(
    await readFile(join(o.work, "out", "pr.md"), "utf8"),
    /replaces/,
  );
  assert.equal(ours.outcome, "dry-run");
  // A dry run reports what it would replace.
  const dry = await finish({
    ...o,
    repo: "elephant-xyz/atlas",
    dryRun: true,
    atlas,
  });
  assert.equal(dry.outcome, "dry-run");
  assert.match(
    await readFile(join(o.work, "out", "pr.md"), "utf8"),
    /replaces \| `someone-else`/,
  );
  const allowed = await finish({
    ...o,
    repo: "elephant-xyz/atlas",
    dryRun: true,
    allowReplace: true,
    atlas,
  });
  assert.equal(allowed.outcome, "dry-run");
});

test("a rebuild to the CID of the last publish publishes nothing", async (t) => {
  const { root, o } = await setup();
  t.after(() => rm(root, { recursive: true, force: true }));
  const first = await publishAll({
    ...o,
    repo: "elephant-xyz/atlas",
    dryRun: true,
    atlas: noPage,
  });
  assert.ok(first.outcome === "dry-run" && "cid" in first);
  // No upload, no PR.
  const same = await finish({
    ...o,
    repo: "elephant-xyz/atlas",
    dryRun: false,
    atlas: noPage,
    last: { at: 1, cid: first.cid!, loans: 3 },
  });
  assert.equal(same.outcome, "unchanged");
});

test("one publish per county work directory at a time", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "publish-lock-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  // A lock held by another live process.
  await writeFile(join(root, ".lock"), String(process.ppid));
  await assert.rejects(lock(root), /Another publish is running/);
  // A lock left by a process that died is taken over.
  await writeFile(join(root, ".lock"), "999999");
  const release = await lock(root);
  await assert.rejects(lock(root), /Another publish is running/);
  await release();
  await writeFile(join(root, ".lock"), String(process.pid));
  await (
    await lock(root)
  )();
});

test("the GitHub client keeps one ready pull request per group on the current main", async () => {
  // Another group merges between the two proposals.
  const pages: Record<string, unknown> = {
    main1: { county: "duval", groups: { tax: { cid: "tax-1" } } },
    main2: { county: "duval", groups: { tax: { cid: "tax-2" } } },
  };
  let main = "main1";
  let branch: string | undefined;
  let open = false;
  const trees: { base: string; page: unknown }[] = [];
  const commits: { tree: string; parents: string[] }[] = [];
  const pulls: string[] = [];
  const calls: string[] = [];
  const send = (async (url: string, init: RequestInit = {}) => {
    const { pathname, searchParams } = new URL(url);
    const path = pathname.slice("/repos/o/atlas".length);
    const call = (init.method ?? "GET") + " " + path;
    calls.push(call);
    const body = init.body ? JSON.parse(String(init.body)) : undefined;
    assert.equal(
      (init.headers as Record<string, string>).authorization,
      "Bearer test-token",
    );
    const ref = "/git/refs/heads/mining-node/mortgage-fl-duval";
    switch (call) {
      case "GET ":
        return Response.json({ default_branch: "main" });
      case "GET /git/ref/heads/main":
        return Response.json({ object: { sha: main } });
      case "GET /git/ref/heads/mining-node/mortgage-fl-duval":
        return branch
          ? Response.json({ object: { sha: branch } })
          : new Response(null, { status: 404 });
      case "GET /git/commits/" + main:
        return Response.json({ tree: { sha: "tree-" + main } });
      case "GET /contents/counties/FL/duval.json":
        assert.equal(searchParams.get("ref"), main);
        return Response.json({
          content: Buffer.from(JSON.stringify(pages[main])).toString("base64"),
        });
      case "POST /git/trees":
        assert.equal(body.tree[0].path, "counties/FL/duval.json");
        trees.push({
          base: body.base_tree,
          page: JSON.parse(body.tree[0].content),
        });
        return Response.json({ sha: "tree" + trees.length }, { status: 201 });
      case "POST /git/commits":
        commits.push({ tree: body.tree, parents: body.parents });
        return Response.json(
          { sha: "commit" + commits.length },
          { status: 201 },
        );
      case "POST /git/refs":
        assert.equal(body.ref, "refs/heads/mining-node/mortgage-fl-duval");
        branch = body.sha;
        return Response.json({}, { status: 201 });
      case "PATCH " + ref:
        assert.equal(body.force, true);
        branch = body.sha;
        return Response.json({});
      case "GET /pulls":
        return Response.json(
          open ? [{ number: 7, html_url: "https://pr/7" }] : [],
        );
      case "POST /pulls":
        assert.equal(body.draft, false);
        open = true;
        pulls.push(call);
        return Response.json({ html_url: "https://pr/7" }, { status: 201 });
      case "PATCH /pulls/7":
        pulls.push(call);
        return Response.json({});
    }
    throw Error("unexpected " + call);
  }) as typeof fetch;
  const atlas = githubAtlas("test-token", send);
  const proposal = (cid: string) => ({
    repo: "o/atlas",
    branch: "mining-node/mortgage-fl-duval",
    path: "counties/FL/duval.json",
    group: "mortgage",
    // Built before tax-2 merged: the older tax entry must not come back.
    content: JSON.stringify({
      county: "duval",
      groups: { tax: { cid: "tax-1" }, mortgage: { cid } },
    }),
    title: "t",
    body: "b",
  });
  assert.equal(await atlas.propose!(proposal("m-1")), "https://pr/7");
  assert.equal(branch, "commit1");
  main = "main2";
  assert.equal(await atlas.propose!(proposal("m-2")), "https://pr/7");
  assert.equal(branch, "commit2");
  assert.deepEqual(pulls, ["POST /pulls", "PATCH /pulls/7"]);
  assert.deepEqual(commits, [
    { tree: "tree1", parents: ["main1"] },
    { tree: "tree2", parents: ["main2"] },
  ]);
  assert.deepEqual(trees, [
    {
      base: "tree-main1",
      page: {
        county: "duval",
        groups: { mortgage: { cid: "m-1" }, tax: { cid: "tax-1" } },
      },
    },
    {
      base: "tree-main2",
      page: {
        county: "duval",
        groups: { mortgage: { cid: "m-2" }, tax: { cid: "tax-2" } },
      },
    },
  ]);

  // A takeover may only replace the CID that the operator approved.
  pages.main3 = { county: "duval", groups: { mortgage: { cid: "theirs-2" } } };
  main = "main3";
  calls.length = 0;
  await assert.rejects(
    atlas.propose!({ ...proposal("m-3"), replaces: "theirs-1" }),
    /mortgage group is now theirs-2, not theirs-1/,
  );
  // It refuses before it looks for a fork, a branch or a pull request.
  assert.equal(calls.at(-1), "GET /contents/counties/FL/duval.json");
  assert.equal(calls.length, 3);
  await atlas.propose!({ ...proposal("m-3"), replaces: "theirs-2" });
  assert.equal(branch, "commit3");
});

test("without push access, the GitHub client proposes from a synced fork in the token owner's account", async () => {
  let main = "main1";
  let forked = false;
  let forkMain = "stale";
  let syncFails = false;
  let branch: string | undefined;
  let open = false;
  const calls: string[] = [];
  const send = (async (url: string, init: RequestInit = {}) => {
    const { pathname, searchParams } = new URL(url);
    const call = (init.method ?? "GET") + " " + pathname;
    const body = init.body ? JSON.parse(String(init.body)) : undefined;
    calls.push(call);
    const missing = new Response(null, { status: 404 });
    const name = "mining-node/mortgage-fl-duval";
    switch (call) {
      case "GET /repos/o/atlas":
        return Response.json({
          name: "atlas",
          default_branch: "main",
          permissions: { push: false },
        });
      case "GET /repos/o/atlas/git/ref/heads/main":
        return Response.json({ object: { sha: main } });
      case "GET /user":
        return Response.json({ login: "miner" });
      case "GET /repos/miner/atlas":
        return forked
          ? Response.json({
              full_name: "miner/atlas",
              fork: true,
              parent: { full_name: "o/atlas" },
            })
          : missing;
      case "POST /repos/o/atlas/forks":
        forked = true;
        return Response.json({ full_name: "miner/atlas" }, { status: 202 });
      case "GET /repos/miner/atlas/git/ref/heads/main":
        return forked ? Response.json({ object: { sha: forkMain } }) : missing;
      case "POST /repos/miner/atlas/merge-upstream":
        if (syncFails) return new Response("conflict", { status: 409 });
        forkMain = main;
        return Response.json({ merge_type: "fast-forward" });
      case "PATCH /repos/miner/atlas/git/refs/heads/main":
        assert.deepEqual(body, { sha: main, force: true });
        forkMain = body.sha;
        return Response.json({});
      case "GET /repos/o/atlas/pulls":
        assert.equal(searchParams.get("head"), "miner:" + name);
        return Response.json(
          open ? [{ number: 7, html_url: "https://pr/7" }] : [],
        );
      case "GET /repos/miner/atlas/git/ref/heads/" + name:
        return branch ? Response.json({ object: { sha: branch } }) : missing;
      case "GET /repos/o/atlas/contents/counties/FL/duval.json":
        return missing;
      case "GET /repos/miner/atlas/git/commits/" + main:
        assert.equal(forkMain, main, "the fork has Atlas main");
        return Response.json({ tree: { sha: "tree-" + main } });
      case "POST /repos/miner/atlas/git/trees":
        return Response.json({ sha: "tree" }, { status: 201 });
      case "POST /repos/miner/atlas/git/commits":
        assert.deepEqual(body.parents, [main]);
        return Response.json({ sha: "commit-" + main }, { status: 201 });
      case "POST /repos/miner/atlas/git/refs":
        branch = body.sha;
        return Response.json({}, { status: 201 });
      case "PATCH /repos/miner/atlas/git/refs/heads/" + name:
        branch = body.sha;
        return Response.json({});
      case "POST /repos/o/atlas/pulls":
        assert.equal(body.head, "miner:" + name);
        assert.equal(body.base, "main");
        open = true;
        return Response.json({ html_url: "https://pr/7" }, { status: 201 });
      case "PATCH /repos/o/atlas/pulls/7":
        return Response.json({});
    }
    throw Error("unexpected " + call);
  }) as typeof fetch;
  const atlas = githubAtlas("token", send, undefined, 0);
  const proposal = {
    repo: "o/atlas",
    branch: "mining-node/mortgage-fl-duval",
    path: "counties/FL/duval.json",
    group: "mortgage",
    content: JSON.stringify({ county: "duval", groups: { mortgage: {} } }),
    title: "t",
    body: "b",
  };
  assert.equal(await atlas.propose!(proposal), "https://pr/7");
  assert.equal(branch, "commit-main1");
  assert.equal(calls.filter((c) => c.endsWith("/forks")).length, 1);
  // Atlas moved on and the fork cannot be synced: it is reset to Atlas main,
  // reused, and the open pull request is updated.
  main = "main2";
  syncFails = true;
  assert.equal(await atlas.propose!(proposal), "https://pr/7");
  assert.equal(branch, "commit-main2");
  assert.equal(calls.filter((c) => c.endsWith("/forks")).length, 1);
  assert.ok(calls.includes("PATCH /repos/o/atlas/pulls/7"));
  // Nothing is written to Atlas itself except its pull request.
  assert.deepEqual(
    calls.filter(
      (c) =>
        !c.startsWith("GET ") &&
        c.includes("/repos/o/atlas/") &&
        !c.includes("/pulls") &&
        !c.endsWith("/forks"),
    ),
    [],
  );
});

type Handlers = Record<
  string,
  (ctx: unknown, input?: unknown) => Promise<unknown>
>;
const handlersOf = (definition: unknown) =>
  (definition as { object: Handlers }).object;

// A minimal Restate object context: state, journaled steps (a failing step
// ends as a terminal error, as after its retries) and a settable clock.
function fakeContext(key: string) {
  const state = new Map<string, unknown>();
  let now = Date.parse("2026-12-16T04:00:00Z");
  const ctx = {
    key,
    state,
    tick: (ms: number) => (now += ms),
    get: async (k: string) => state.get(k) ?? null,
    set: (k: string, v: unknown) => state.set(k, structuredClone(v)),
    date: { now: async () => now },
    run: async (_name: string, fn: () => Promise<unknown>) => {
      try {
        return await fn();
      } catch (e) {
        if (e instanceof r.TerminalError) throw e;
        throw new r.TerminalError(String(e instanceof Error ? e.message : e));
      }
    },
  };
  return ctx;
}

test("the MortgagePublisher object arms, waits for the schedule, then dry-runs and reports counts", async (t) => {
  const { root, store, source } = await setup();
  t.after(() => rm(root, { recursive: true, force: true }));
  const { cli, calls } = fakeCli();
  const done: string[] = [];
  let lookups = 0;
  const publisher = mortgagePublisher({
    store,
    root,
    load: async () => ({ counties: { duval: c } }) as never,
    resolveCli: async () => {
      lookups++;
      return testCli();
    },
    clients: (_county, pin) => {
      assert.equal(pin.version, "2.3.0");
      return { cli, atlas: noPage };
    },
    done: (_ctx, county) => done.push(county),
  });
  const handlers = handlersOf(publisher);
  const c = {
    county: "duval",
    state: "FL",
    owner: "studio",
    dataGroup: "Mortgage",
    packagePath: "/nonexistent/duval.zip",
    sha256: "a".repeat(64),
    publish: {
      enabled: true,
      schedule: { cron: "0 5 * * *", timeZone: "UTC" },
      onBackfillEnd: false,
      atlasRepo: "elephant-xyz/atlas",
      dryRun: true,
      concurrency: 2,
      allowReplace: false,
      timeoutMs: 300000,
      package: source,
    },
  } as unknown as PublishCounty;
  const ctx = fakeContext("duval");
  const status = () => ctx.state.get("status") as PublisherStatus;
  await handlers.nudge(ctx, { c });
  assert.equal(status().stage, "idle");
  assert.equal(lookups, 0);
  assert.equal(calls.length, 0);
  ctx.tick(3600000); // 05:00 passes
  await handlers.nudge(ctx, { c });
  assert.equal(status().stage, "dry-run");
  assert.equal(status().reason, "schedule");
  assert.equal(status().cliVersion, "2.3.0");
  assert.equal(lookups, 1);
  assert.deepEqual(status().counts, {
    documents: 3,
    built: 3,
    failed: 0,
    loans: 3,
    uploaded: 0,
  });
  assert.equal(status().last, undefined);
  assert.ok(status().lastBuild?.cid);
  assert.deepEqual(done, ["duval", "duval"]);
  // The next day, nothing changed: no new build.
  const before = calls.length;
  ctx.tick(86400000);
  await handlers.nudge(ctx, { c });
  assert.equal(status().stage, "unchanged");
  assert.equal(lookups, 2);
  assert.equal(calls.length, before);
  // A dry run on a finished backfill leaves it due for the first real
  // publish, retried a day later rather than every minute.
  const onEnd = { ...c, publish: { ...c.publish, onBackfillEnd: true } };
  await handlers.nudge(ctx, { c: onEnd, backfill: "initial" });
  assert.equal(status().reason, "schedule");
  ctx.tick(86400000);
  await handlers.nudge(ctx, { c: onEnd, backfill: "initial" });
  assert.equal(status().reason, "backfill");
  assert.equal(status().backfillPublished, undefined);
  const attempt = status().lastAttempt;
  ctx.tick(60000);
  await handlers.nudge(ctx, { c: onEnd, backfill: "initial" });
  assert.equal(status().lastAttempt, attempt);
  // A publish without a token is blocked, not retried forever.
  const real = { ...c, publish: { ...c.publish, dryRun: false } };
  const blocked = mortgagePublisher({
    store,
    root,
    load: async () => ({}) as never,
  });
  const saved = process.env.ATLAS_GITHUB_TOKEN;
  delete process.env.ATLAS_GITHUB_TOKEN;
  try {
    ctx.tick(86400000);
    await handlersOf(blocked).nudge(ctx, { c: real });
  } finally {
    if (saved !== undefined) process.env.ATLAS_GITHUB_TOKEN = saved;
  }
  assert.equal(status().stage, "blocked");
  assert.match(status().error!, /ATLAS_GITHUB_TOKEN/);
  assert.ok(status().failingSince);
});

const liveDuval = (source: unknown) =>
  ({
    county: "duval",
    state: "FL",
    owner: "studio",
    dataGroup: "Mortgage",
    publish: {
      enabled: true,
      onBackfillEnd: true,
      atlasRepo: "elephant-xyz/atlas",
      dryRun: false,
      concurrency: 1,
      allowReplace: false,
      timeoutMs: 300000,
      package: source,
    },
  }) as unknown as PublishCounty;

test("a finished backfill is covered by a publish, not by an empty build", async (t) => {
  for (const fail of [["2020000001", "2021000002", "2022000003"], []]) {
    const { root, store, source } = await setup();
    t.after(() => rm(root, { recursive: true, force: true }));
    const { cli } = fakeCli(fail);
    const limited: string[] = [];
    const c = liveDuval(source);
    const publisher = mortgagePublisher({
      store,
      root,
      load: async () => ({ counties: { duval: c } }) as never,
      resolveCli: testCli,
      clients: () => ({
        cli,
        atlas: { ...noPage, propose: async () => "https://pr/1" },
      }),
      limitUpload: (car, upload) => {
        limited.push(basename(car));
        return upload();
      },
    });
    const ctx = fakeContext("duval");
    await handlersOf(publisher).nudge(ctx, { c, backfill: "initial" });
    const status = ctx.state.get("status") as PublisherStatus;
    const published = !fail.length;
    assert.equal(status.stage, published ? "published" : "empty");
    assert.equal(status.backfillPublished, published ? "initial" : undefined);
    assert.deepEqual(limited, published ? ["duval-mortgage.car"] : []);
  }
});

test("a mortgage build refused for lack of space keeps the loans and waits for the schedule", async (t) => {
  const { root, store, source } = await setup();
  t.after(() => rm(root, { recursive: true, force: true }));
  const { cli, calls } = fakeCli();
  const c = liveDuval(source);
  Object.assign(c.publish, {
    schedule: { cron: "0 * * * *", timeZone: "UTC" },
  });
  let full = true;
  const publisher = mortgagePublisher({
    store,
    root,
    load: async () => ({ counties: { duval: c } }) as never,
    resolveCli: testCli,
    clients: () => ({
      cli: async (args, ...rest) => {
        if (full && args[0] === "export-tables") {
          assert.deepEqual(args.slice(-2), ["--keep-free", "10000000000"]);
          return noRoom;
        }
        return cli(args, ...rest);
      },
      atlas: { ...noPage, propose: async () => "https://pr/1" },
    }),
  });
  const ctx = fakeContext("duval");
  const nudge = async (ms: number) => {
    ctx.tick(ms);
    await handlersOf(publisher).nudge(ctx, { c });
    return ctx.state.get("status") as PublisherStatus;
  };
  await nudge(0);
  const refused = await nudge(3600000);
  assert.equal(refused.stage, "blocked");
  assert.equal(refused.error, "blocked: " + NO_ROOM);
  full = false;
  const before = calls.length;
  assert.equal((await nudge(60000)).stage, "blocked");
  assert.equal(calls.length, before);
  assert.equal((await nudge(3600000)).stage, "published");
  // Every loan was still there.
  assert.ok(!calls.slice(before).some((x) => x.args[0] === "transform"));
});

test("a publish that waited for its upload does not upload once its settings changed or its attempt ended", async (t) => {
  for (const change of [
    { enabled: false },
    { dryRun: true },
    { verificationId: "e2e-1" },
    // The same change, seen first by a retry of the step.
    "retried",
    "aborted",
  ]) {
    const { root, store, source } = await setup();
    t.after(() => rm(root, { recursive: true, force: true }));
    const { cli, calls } = fakeCli();
    const c = liveDuval(source);
    let current = c;
    if (change === "retried")
      current = { ...c, publish: { ...c.publish, verificationId: "e2e-1" } };
    const attempt = new AbortController();
    const publisher = mortgagePublisher({
      store,
      root,
      load: async () => ({ counties: { duval: current } }) as never,
      resolveCli: testCli,
      clients: () => ({
        cli,
        atlas: {
          ...noPage,
          propose: async () => assert.fail("proposed"),
        },
      }),
      limitUpload: (_car, upload) => {
        if (change === "aborted") attempt.abort();
        else if (typeof change === "object")
          current = { ...c, publish: { ...c.publish, ...change } };
        return upload();
      },
    });
    const ctx = {
      ...fakeContext("duval"),
      request: () => ({ attemptCompletedSignal: attempt.signal }),
    };
    await handlersOf(publisher).nudge(ctx, { c, backfill: "initial" });
    const status = ctx.state.get("status") as PublisherStatus;
    assert.equal(status.stage, change === "aborted" ? "failed" : "blocked");
    assert.ok(!calls.some((call) => call.args[0] === "upload"));
  }
});

// The real chain on real Duval PDFs. Needs elephant-cli 2.2+ with OCR and Seedless
// Mortgage hashing, the built county-scripts
// mortgage package and a directory of archived Duval documents:
//   ELEPHANT_CLI=... MORTGAGE_PACKAGE=.../dist/mortgage.zip MORTGAGE_PDFS=.../duval npm test
const binary = process.env.ELEPHANT_CLI ?? "elephant-cli";
const hasTransform = (() => {
  try {
    execFileSync(binary, ["transform", "--help"], { stdio: "ignore" });
    return true;
  } catch {
    return false;
  }
})();
const pdfs = process.env.MORTGAGE_PDFS;
const mortgageZip = process.env.MORTGAGE_PACKAGE;
test(
  "real elephant-cli transforms archived Duval PDFs into a valid county CAR",
  {
    skip:
      !(hasTransform && pdfs && mortgageZip) &&
      "needs elephant-cli transform, MORTGAGE_PDFS and MORTGAGE_PACKAGE",
    timeout: 600000,
  },
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), "publish-real-"));
    t.after(() => rm(root, { recursive: true, force: true }));
    const files = new Map<string, Buffer>();
    // The two shortest documents keep OCR to about half a minute.
    for (const instrument of ["2025076365", "2020070898"]) {
      const index = JSON.parse(
        await readFile(join(pdfs!, instrument, "index.json"), "utf8"),
      );
      const year = index.recordDate.slice(0, 4);
      const base = `documents/FL/duval/${year}/${instrument}/`;
      files.set(base + "index.json", Buffer.from(JSON.stringify(index)));
      files.set(
        base + "document.pdf",
        await readFile(join(pdfs!, instrument, "document.pdf")),
      );
    }
    const store = {
      get: async (k: string) => files.get(k) ?? null,
      async *list(prefix: string) {
        for (const k of files.keys()) if (k.startsWith(prefix)) yield k;
      },
    };
    const bytes = await readFile(mortgageZip!);
    const mortgage = await loadMortgagePackage(
      {
        packagePath: mortgageZip!,
        sha256: createHash("sha256").update(bytes).digest("hex"),
      },
      join(root, "duval"),
    );
    const result = await publishAll({
      state: "FL",
      county: "duval",
      dataGroup: "Mortgage",
      fips: "12031",
      work: join(root, "duval"),
      store,
      mortgage,
      cli: elephantCli(binary),
      repo: "elephant-xyz/atlas",
      dryRun: true,
      atlas: noPage,
      log: (line) => t.diagnostic(line),
    });
    assert.equal(result.outcome, "dry-run");
    assert.ok("summary" in result && result.summary);
    assert.equal(result.summary.loans, 2, JSON.stringify(result.summary));
    assert.match(result.cid!, /^bag/);
    const page = JSON.parse(
      await readFile(
        join(root, "duval", "out", "atlas", "counties", "FL", "duval.json"),
        "utf8",
      ),
    );
    assert.equal(page.groups.mortgage.cid, result.cid);
    assert.ok(Object.keys(result.summary.completion).length > 0);
  },
);

test("the Atlas group key, PR text and branch follow the county's data group", () => {
  assert.equal(groupKey("Mortgage"), "mortgage");
  assert.equal(groupKey("Permit"), "permit");
  assert.equal(groupKey("Property Improvement"), "property_improvement");
  const pr = pullRequest(
    {
      state: "FL",
      county: "duval",
      fips: "12031",
      dataGroup: "Permit",
      dryRun: true,
    },
    {
      summary: {
        loans: 1,
        seeded: 0,
        seedless: 1,
        documents: 1,
        held: 0,
        failed: 0,
        completion: {},
        failures: {},
      },
      keys: ["a"],
      group: { cid: "bafy", tables: "t", schema: "s" },
    } as unknown as Parameters<typeof pullRequest>[1],
    { version: "1.0.0", sha256: "b".repeat(64) },
  );
  assert.match(pr.title, /^FL\/duval: permit group/);
  assert.match(pr.body, /^Permit group for duval/);
  assert.match(pr.body, /\| groups\.permit cid \| `bafy` \|/);
  assert.doesNotMatch(pr.title + pr.body, /mortgage/i);
});

test("the legacy operator endpoint cannot publish a CLI county", async (t) => {
  const { root, store } = await setup();
  t.after(() => rm(root, { recursive: true, force: true }));
  const publisher = mortgagePublisher({
    root,
    store,
    load: async () =>
      ({
        nodeId: "studio",
        counties: {
          duval: {
            owner: "studio",
            prepare: {},
            publish: { enabled: true, dryRun: true },
          },
        },
      }) as never,
    resolveCli: async () => {
      throw Error("unexpected legacy run");
    },
  });
  await assert.rejects(
    handlersOf(publisher).run(fakeContext("duval")),
    /not enabled/,
  );
});

test("a proposal in conflict is put on the current page, unless its own group changed there", async () => {
  const path = "counties/GA/henry.json";
  const page = (groups: Record<string, string>) => ({
    county: "henry",
    state: "GA",
    fips: "13151",
    groups: Object.fromEntries(
      Object.entries(groups).map(([group, cid]) => [
        group,
        { cid, schema: "s", tables: "t" },
      ]),
    ),
  });
  const pages: Record<string, unknown> = {
    parent: page({}),
    head: page({ tax: "ours" }),
  };
  const pull = {
    number: 7,
    html_url: "https://github.com/o/atlas/pull/7",
    state: "open",
    mergeable: false as boolean | null,
    draft: false,
    title: "GA/henry: tax group",
    body: "Tax",
    head: {
      sha: "head",
      ref: "mining-node/tax-ga-henry",
      repo: { full_name: "o/atlas" },
    },
    base: { ref: "main" },
  };
  let written: unknown[] = [];
  let branch = "head";
  const send = (async (url: string, init: RequestInit = {}) => {
    const { pathname, searchParams } = new URL(url);
    const [, repo, at] = /^\/repos\/(\w+\/atlas)(.*)$/.exec(pathname)!;
    if (init.method) {
      assert.equal(repo, pull.head.repo.full_name);
      written.push([init.method, at, JSON.parse(String(init.body))]);
      return Response.json({ sha: "new" });
    }
    const file = pages[searchParams.get("ref")!];
    const content = Buffer.from(JSON.stringify(file ?? 0)).toString("base64");
    const answers: Record<string, unknown> = {
      "/pulls/7": pull,
      "/git/commits/head": { parents: [{ sha: "parent" }] },
      "/git/commits/now": { tree: { sha: "tree" } },
      "/git/ref/heads/main": { object: { sha: "now" } },
      ["/git/ref/heads/" + pull.head.ref]: { object: { sha: branch } },
      ["/contents/" + path]: file && { content },
    };
    assert.ok(at in answers, at);
    return Response.json(answers[at] ?? {}, {
      status: answers[at] ? 200 : 404,
    });
  }) as typeof fetch;
  let verify = async (_listed?: string) => {};
  const refresh = async (now: unknown, cid = "ours") => {
    pages.now = now;
    written = [];
    await githubAtlas("token", send).refresh!({
      repo: "o/atlas",
      url: pull.html_url,
      path,
      group: "tax",
      cid,
      verify: (listed) => verify(listed),
    });
    // oxlint-disable-next-line typescript/no-explicit-any -- bodies of many shapes
    return written as [string, string, any][];
  };

  const writes = await refresh({
    ...page({ county: "sibling" }),
    fips: "corrected",
  });
  assert.deepEqual(
    writes.map(([method, at]) => method + " " + at),
    [
      "POST /git/trees",
      "POST /git/commits",
      "PATCH /git/refs/heads/mining-node/tax-ga-henry",
    ],
  );
  assert.deepEqual(JSON.parse(writes[0][2].tree[0].content), {
    ...page({ county: "sibling", tax: "ours" }),
    fips: "corrected",
  });
  assert.deepEqual(writes[1][2].parents, ["now"]);
  assert.deepEqual(writes[2][2], { sha: "new", force: true });
  pull.head.repo.full_name = "fork/atlas";
  assert.equal((await refresh(page({ county: "sibling" }))).length, 3);

  // The group is new to the page, so any version there is somebody else's.
  assert.deepEqual(await refresh(page({ tax: "somebody else's" })), []);
  assert.deepEqual(await refresh(page({ county: "sibling" }), "other"), []);
  // The page was removed: its other groups must not come back.
  pages.parent = page({ county: "sibling" });
  pages.head = page({ county: "sibling", tax: "ours" });
  assert.deepEqual(await refresh(undefined), []);
  // This node may no longer replace the group.
  pages.parent = page({ tax: "foreign" });
  pages.head = page({ tax: "ours" });
  verify = async (listed) => {
    throw Error("must not replace " + listed);
  };
  await assert.rejects(refresh(page({ tax: "foreign" })), /replace foreign/);
  assert.deepEqual(written, []);
  verify = async () => {};
  pages.parent = page({});
  // Somebody pushed meanwhile.
  branch = "newer";
  assert.ok(
    (await refresh(page({ county: "sibling" }))).every(([m]) => m === "POST"),
  );
  branch = "head";
  const open = { state: "open", mergeable: false, draft: false };
  for (const change of [
    { mergeable: null },
    { draft: true },
    { state: "closed" },
  ]) {
    Object.assign(pull, open, change);
    assert.deepEqual(await refresh(page({ county: "sibling" })), []);
  }
});

test("Atlas verification creates an isolated draft and never writes an existing branch", async () => {
  const branch =
    "mining-node-e2e/check-49/mining-node/property_improvement-ca-sacramento";
  const proposal = {
    repo: "o/atlas",
    branch: "mining-node/property_improvement-ca-sacramento",
    path: "counties/CA/sacramento.json",
    group: "property_improvement",
    content: JSON.stringify({ groups: { property_improvement: {} } }),
    title: "Sacramento",
    body: "Verification",
  };
  let existing = false;
  const writes: string[] = [];
  const send = (async (url: string, init: RequestInit = {}) => {
    const path = new URL(url).pathname.slice("/repos/o/atlas".length);
    const json = (body: unknown, status = 200) =>
      new Response(JSON.stringify(body), { status });
    if (init.method) {
      const data = JSON.parse(String(init.body));
      writes.push(path);
      if (path === "/git/refs") {
        assert.equal(data.ref, "refs/heads/" + branch);
        assert.equal(data.sha, "new");
        existing = true;
        return json({}, 201);
      }
      if (path === "/git/trees" || path === "/git/commits")
        return json({ sha: "new" }, 201);
      assert.equal(path, "/pulls");
      assert.equal(data.draft, true);
      assert.equal(data.head, branch);
      assert.match(data.title, /DO NOT MERGE/);
      return json(
        { html_url: "https://github.com/o/atlas/pull/2", draft: true },
        201,
      );
    }
    if (!path) return json({ default_branch: "main" });
    if (path === "/git/ref/heads/main")
      return json({ object: { sha: "base" } });
    if (path === "/pulls") return json([]);
    if (path === "/contents/" + proposal.path) return json({}, 404);
    if (path === "/git/commits/base") return json({ tree: { sha: "tree" } });
    assert.equal(path, "/git/ref/heads/" + branch);
    return existing ? json({ object: { sha: "old" } }) : json({}, 404);
  }) as typeof fetch;
  const atlas = githubAtlas("token", send, "check-49");
  assert.equal(
    await atlas.propose!(proposal),
    "https://github.com/o/atlas/pull/2",
  );
  assert.deepEqual(writes, [
    "/git/trees",
    "/git/commits",
    "/git/refs",
    "/pulls",
  ]);
  writes.length = 0;
  await assert.rejects(atlas.propose!(proposal), /already exists/);
  assert.deepEqual(writes, []);
});
