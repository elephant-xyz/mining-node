import assert from "node:assert/strict";
import { execFile, fork } from "node:child_process";
import { createHash, randomBytes } from "node:crypto";
import { once } from "node:events";
import fs from "node:fs";
import {
  lstat,
  mkdir,
  mkdtemp,
  readdir,
  link,
  open,
  readFile,
  rename,
  rm,
  stat,
  symlink,
  utimes,
  writeFile,
} from "node:fs/promises";
import {
  createServer,
  type IncomingMessage,
  type ServerResponse,
} from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { test, type TestContext } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { promisify } from "node:util";
import { gzipSync, zstdCompressSync, zstdDecompressSync } from "node:zlib";
import {
  areOnIpfs,
  cacheCandidate,
  cachedCarIntact,
  localBaseline,
  packCar,
  packedBaseline,
  pruneCars,
  requireBaseline,
} from "../src/car-cache.ts";
import { carBytes } from "../src/car-size.ts";
import { DamagedCar, readPacked } from "../src/pack-car.ts";
import { NoSpace, type Cli } from "../src/mortgage-publish.ts";
import { carText } from "./shared-input-harness.ts";

const sha = (body: string) => createHash("sha256").update(body).digest("hex");

async function makeWork(t: TestContext, tag: string) {
  const dir = await mkdtemp(join(tmpdir(), `car-cache-${tag}-`));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return dir;
}

function makeValidateCli(expectedByContent: Map<string, string>) {
  const calls: string[][] = [];
  const cli: Cli = async (args) => {
    calls.push(args);
    assert.equal(args[0], "validate");
    const csv = args.indexOf("--output-csv");
    assert.ok(
      csv > 1,
      "validation diagnostics must stay out of the service cwd",
    );
    assert.equal(dirname(args[csv + 1]), dirname(args[1]));
    await writeFile(args[csv + 1], "diagnostics");
    const rootIdx = args.indexOf("--expected-root");
    assert.ok(rootIdx > 1, "expected --expected-root flag");
    const carPath = args[1];
    assert.ok(carPath.endsWith(".car"), "the CLI refuses a root for others");
    const expectedRoot = args[rootIdx + 1];
    const actualRoot = expectedByContent.get(
      await carText(carPath).catch(() => "damaged"),
    );
    if (actualRoot === expectedRoot) {
      return {
        ok: true,
        report: { command: "validate", valid: true, root: actualRoot },
      };
    }
    return {
      ok: false,
      report: {
        command: "validate",
        valid: false,
        error: `root mismatch: expected ${expectedRoot}, got ${actualRoot ?? "invalid"}`,
      },
    };
  };
  return { cli, calls };
}

async function startGateway(
  t: TestContext,
  handler: (req: IncomingMessage, res: ServerResponse) => void,
) {
  const server = createServer(handler);
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(
    () =>
      new Promise<void>((resolve) => {
        server.closeAllConnections();
        server.close(() => resolve());
      }),
  );
  const { port } = server.address() as AddressInfo;
  return `http://127.0.0.1:${port}`;
}

test("cacheCandidate validates via CLI, hardlinks into work/cars/<cid>.car, survives transient out removal, and is idempotent", async (t) => {
  const work = await makeWork(t, "cache-ok");
  const out = join(work, "out");
  const car = join(out, "pinal-county.car");
  const cid = "bagu1234567890abcdef";
  const carBytes = "car-payload-v1";
  await mkdir(out, { recursive: true });
  await writeFile(car, carBytes);

  const { cli, calls } = makeValidateCli(new Map([[carBytes, cid]]));

  await cacheCandidate(work, car, cid, cli);

  const cached = join(work, "cars", `${cid}.car`);
  const [srcStat, dstStat] = await Promise.all([stat(car), stat(cached)]);
  assert.equal(srcStat.ino, dstStat.ino, "cached CAR should be hardlinked");
  assert.equal(await readFile(cached, "utf8"), carBytes);
  assert.equal(calls.length, 1);
  assert.equal(calls[0][0], "validate");
  assert.ok(calls[0][1].endsWith(".car"));
  assert.deepEqual(calls[0].slice(2, 4), ["--expected-root", cid]);

  // Idempotent when called again with the same source car.
  await cacheCandidate(work, car, cid, cli);
  assert.equal(await readFile(cached, "utf8"), carBytes);
  assert.deepEqual(await readdir(join(work, "cars")), [`${cid}.car`]);

  // Removing transient work/out leaves durable cached CAR intact.
  await rm(out, { recursive: true, force: true });
  assert.equal(await readFile(cached, "utf8"), carBytes);

  // Idempotent when called again with a fresh file containing the same CID.
  await mkdir(out, { recursive: true });
  await writeFile(car, carBytes);
  await cacheCandidate(work, car, cid, cli);
  assert.equal(await readFile(cached, "utf8"), carBytes);
  assert.deepEqual(await readdir(join(work, "cars")), [`${cid}.car`]);
});

test("cacheCandidate rejects validation failures, path injection, empty files, and symlinks without leaving temps", async (t) => {
  const work = await makeWork(t, "cache-reject");
  const out = join(work, "out");
  await mkdir(out, { recursive: true });
  const goodCar = join(out, "good.car");
  const badCar = join(out, "bad.car");
  const emptyCar = join(out, "empty.car");
  const linkCar = join(out, "link.car");
  await writeFile(goodCar, "good-bytes");
  await writeFile(badCar, "bad-bytes");
  await writeFile(emptyCar, "");
  await symlink(goodCar, linkCar);

  const cid = "county-deadbeef";
  const { cli } = makeValidateCli(new Map([["good-bytes", cid]]));

  // Root mismatch / validation failure leaves no cached file and no temp files.
  await assert.rejects(
    () => cacheCandidate(work, badCar, cid, cli),
    /validation failed/i,
  );
  assert.deepEqual(await readdir(join(work, "cars")), []);

  // Path injection CIDs are rejected before touching disk.
  for (const badCid of [
    "",
    ".",
    "..",
    "../escape",
    "a/b",
    "a\\b",
    ".hidden",
    "-flag",
    "cid with space",
    "cid\0null",
    "cid.car",
  ]) {
    await assert.rejects(
      () => cacheCandidate(work, goodCar, badCid, cli),
      /Invalid CAR CID/i,
    );
  }

  // Empty source and symlinked source are rejected.
  await assert.rejects(
    () => cacheCandidate(work, emptyCar, cid, cli),
    /regular file/i,
  );
  await assert.rejects(
    () => cacheCandidate(work, linkCar, cid, cli),
    /regular file/i,
  );

  // Existing valid cached CAR is preserved if a bad candidate later fails validation.
  await cacheCandidate(work, goodCar, cid, cli);
  await assert.rejects(
    () => cacheCandidate(work, badCar, cid, cli),
    /validation failed/i,
  );
  assert.equal(
    await readFile(join(work, "cars", `${cid}.car`), "utf8"),
    "good-bytes",
  );
  assert.deepEqual(await readdir(join(work, "cars")), [`${cid}.car`]);

  // Symlinked destination is rejected and untouched.
  const otherCid = "baguothercid1234";
  const otherDest = join(work, "cars", `${otherCid}.car`);
  await symlink(goodCar, otherDest);
  const { cli: otherCli } = makeValidateCli(
    new Map([["good-bytes", otherCid]]),
  );
  await assert.rejects(
    () => cacheCandidate(work, goodCar, otherCid, otherCli),
    /regular file/i,
  );
  assert.ok((await lstat(otherDest)).isSymbolicLink());

  // Symlinked work/cars directory is rejected.
  const symWork = await makeWork(t, "cache-symdir");
  const realDir = join(symWork, "real");
  await mkdir(realDir);
  await symlink(realDir, join(symWork, "cars"));
  await assert.rejects(
    () => cacheCandidate(symWork, goodCar, cid, cli),
    /regular directory/i,
  );
});

test("requireBaseline returns verified local cached CAR without hitting gateway and rejects symlinks/path injection", async (t) => {
  const work = await makeWork(t, "baseline-hit");
  const out = join(work, "out");
  await mkdir(out, { recursive: true });
  const car = join(out, "county.car");
  const cid = "bagubaseline00001";
  const carBytes = "verified-baseline-car";
  await writeFile(car, carBytes);

  const { cli, calls } = makeValidateCli(new Map([[carBytes, cid]]));
  await cacheCandidate(work, car, cid, cli);
  calls.length = 0;

  let fetchCalls = 0;
  const neverFetch: typeof fetch = async () => {
    fetchCalls++;
    throw new Error("should not hit gateway on verified cache hit");
  };
  const hit = (c = cid) =>
    requireBaseline(work, c, cli, "https://gateway.example", {
      fetch: neverFetch,
    });

  const cachedPath = join(work, "cars", `${cid}.car`);
  assert.equal(await hit(), cachedPath);
  assert.equal(fetchCalls, 0);
  assert.deepEqual(
    calls.map((call) => call.slice(0, 4)),
    [["validate", cachedPath, "--expected-root", cid]],
  );

  // A schema problem alone cannot be repaired by downloading the same bytes.
  await assert.rejects(
    requireBaseline(
      work,
      cid,
      async () => ({
        ok: false,
        report: {
          root: cid,
          valid: false,
          errors: { lexicon: 1 },
          error_count: 1,
        },
      }),
      undefined,
      { fetch: neverFetch },
    ),
    /lexicon/i,
  );
  assert.equal(fetchCalls, 0);

  // Corrupt or symlinked prune metadata must never block verified cache reads or candidate caching.
  const metaPath = join(work, "cars", ".retired.json");
  await writeFile(metaPath, "{corrupt-json");
  assert.equal(await hit(), cachedPath);
  await cacheCandidate(work, car, cid, cli);
  await rm(metaPath);
  await symlink(car, metaPath);
  assert.equal(await hit(), cachedPath);
  await cacheCandidate(work, car, cid, cli);

  // Rejects path injection CIDs.
  await assert.rejects(() => hit("../etc/passwd"), /Invalid CAR CID/i);

  // Rejects symlinked cached CAR without replacing or following it.
  const symCid = "bagusymbaseline1";
  const symPath = join(work, "cars", `${symCid}.car`);
  await symlink(car, symPath);
  await assert.rejects(() => hit(symCid), /regular file/i);
  assert.ok((await lstat(symPath)).isSymbolicLink());
  assert.equal(fetchCalls, 0);
});

test("requireBaseline streams missing or corrupt CAR from IPFS gateway (including gzip), validates before commit, and rejects bad responses", async (t) => {
  const work = await makeWork(t, "baseline-gateway");
  const cid = "bagugateway00001";
  const validBytes = "streamed-valid-car-bytes-".repeat(200);
  const requests: string[] = [];
  let mode: "ok" | "gzip" | "wrong-content" | "not-found" | "no-content" = "ok";

  const gateway = await startGateway(t, (req, res) => {
    requests.push(req.url ?? "");
    if (mode === "not-found") {
      res.writeHead(404);
      res.end("missing");
      return;
    }
    if (mode === "no-content") {
      res.writeHead(204);
      res.end();
      return;
    }
    if (mode === "gzip") {
      const gz = gzipSync(Buffer.from(validBytes));
      res.writeHead(200, {
        "content-type": "application/vnd.ipld.car",
        "content-encoding": "gzip",
        "content-length": String(gz.length),
      });
      res.end(gz);
      return;
    }
    res.writeHead(200, { "content-type": "application/vnd.ipld.car" });
    if (mode === "wrong-content") {
      res.end("different-root-bytes");
      return;
    }
    res.write(validBytes.slice(0, 10));
    res.end(validBytes.slice(10));
  });

  const { cli } = makeValidateCli(new Map([[validBytes, cid]]));

  // Cache miss streams from <gateway>/ipfs/<cid>?format=car and commits atomically.
  const path = await requireBaseline(work, cid, cli, gateway + "/");
  assert.equal(path, join(work, "cars", `${cid}.car`));
  assert.equal(await readFile(path, "utf8"), validBytes);
  assert.deepEqual(requests, [`/ipfs/${cid}?format=car`]);
  assert.deepEqual(await readdir(join(work, "cars")), [`${cid}.car`]);

  // Gzip-compressed gateway response with compressed Content-Length succeeds.
  await rm(path);
  mode = "gzip";
  assert.equal(await requireBaseline(work, cid, cli, gateway), path);
  assert.equal(await readFile(path, "utf8"), validBytes);

  // Corrupt cached regular file is repaired from gateway after validation.
  mode = "ok";
  await writeFile(path, "corrupted-local-car");
  const repaired = await requireBaseline(work, cid, cli, gateway);
  assert.equal(repaired, path);
  assert.equal(await readFile(path, "utf8"), validBytes);

  // Empty cached regular file is also treated as corrupt and repaired.
  await writeFile(path, "");
  assert.equal(await requireBaseline(work, cid, cli, gateway), path);
  assert.equal(await readFile(path, "utf8"), validBytes);

  // Gateway root mismatch is rejected without committing or leaving temp files.
  const missCid = "bagumismatch0002";
  mode = "wrong-content";
  await assert.rejects(
    () => requireBaseline(work, missCid, cli, gateway),
    /validation failed/i,
  );
  assert.deepEqual(await readdir(join(work, "cars")), [`${cid}.car`]);

  // HTTP 404 and HTTP 204 are rejected without leaving temp files.
  mode = "not-found";
  await assert.rejects(
    () => requireBaseline(work, missCid, cli, gateway),
    /HTTP 404/i,
  );
  mode = "no-content";
  await assert.rejects(
    () => requireBaseline(work, missCid, cli, gateway),
    /HTTP 204/i,
  );
  assert.deepEqual(await readdir(join(work, "cars")), [`${cid}.car`]);

  // Invalid gateway URLs are rejected.
  await assert.rejects(
    () => requireBaseline(work, missCid, cli, "file:///etc/passwd"),
    /gateway/i,
  );

  // The default is Filebase, where Atlas CARs are pinned.
  const seenUrls: string[] = [];
  const defaultWork = await makeWork(t, "baseline-default-gw");
  const fakeFetch: typeof fetch = async (input) => {
    seenUrls.push(String(input));
    return new Response(validBytes, { status: 200 });
  };
  await requireBaseline(defaultWork, cid, cli, undefined, { fetch: fakeFetch });
  assert.deepEqual(seenUrls, [
    `https://ipfs.filebase.io/ipfs/${cid}?format=car`,
  ]);

  // CLI execution error on existing cache propagates without hitting gateway.
  const reqCountBefore = requests.length;
  const throwingCli: Cli = async () => {
    throw new Error("elephant-cli ENOENT");
  };
  await assert.rejects(
    () => requireBaseline(work, cid, throwingCli, gateway),
    /elephant-cli ENOENT/,
  );
  assert.equal(requests.length, reqCountBefore);
});

test("requireBaseline falls back from Filebase to ipfs.io, and reports both when neither works", async (t) => {
  const cid = "bagufallback0001";
  const validBytes = "fallback-valid-car-bytes-".repeat(50);
  const { cli } = makeValidateCli(new Map([[validBytes, cid]]));
  const filebase = `https://ipfs.filebase.io/ipfs/${cid}?format=car`;
  const ipfsIo = `https://ipfs.io/ipfs/${cid}?format=car`;
  const run = async (
    name: string,
    answer: (url: string) => Response,
    gateway?: string,
  ) => {
    const work = await makeWork(t, name);
    const urls: string[] = [];
    const send: typeof fetch = async (input) => {
      urls.push(String(input));
      return answer(String(input));
    };
    const result = await requireBaseline(work, cid, cli, gateway, {
      fetch: send,
      retryMs: 0,
    }).then(
      (path) => ({ path }),
      (error: Error) => ({ error }),
    );
    return { urls, ...result };
  };

  // Filebase answers 5xx: ipfs.io serves it.
  const down = await run("fallback-5xx", (url) =>
    url.startsWith("https://ipfs.filebase.io")
      ? new Response("bad gateway", { status: 502 })
      : new Response(validBytes, { status: 200 }),
  );
  assert.deepEqual(down.urls, [filebase, ipfsIo]);
  assert.ok(
    "path" in down && (await readFile(down.path, "utf8")) === validBytes,
  );

  // Filebase serves a copy that does not validate: ipfs.io serves it.
  const wrong = await run(
    "fallback-invalid",
    (url) =>
      new Response(
        url.startsWith("https://ipfs.filebase.io") ? "other-root" : validBytes,
        { status: 200 },
      ),
  );
  assert.deepEqual(wrong.urls, [filebase, ipfsIo]);
  assert.ok("path" in wrong);

  // A gateway that is busy for a moment is asked again.
  let busy = 2;
  const later = await run("fallback-busy", () =>
    busy-- > 0
      ? new Response("busy", { status: 429 })
      : new Response(validBytes, { status: 200 }),
  );
  assert.deepEqual(later.urls, [filebase, filebase, filebase]);
  assert.ok("path" in later);

  // Both fail: one error names each gateway, and the issue stays an upload one.
  const both = await run(
    "fallback-none",
    (url) =>
      new Response("no", {
        status: url.startsWith("https://ipfs.filebase.io") ? 504 : 429,
      }),
  );
  assert.deepEqual(both.urls, [filebase, ...Array(6).fill(ipfsIo)]);
  assert.ok("error" in both);
  assert.match(
    both.error.message,
    /^IPFS gateway GET \/ipfs\/bagufallback0001 failed on every gateway: ipfs\.filebase\.io: .*HTTP 504; ipfs\.io: .*HTTP 429$/,
  );

  // A configured gateway replaces the defaults, with no fallback.
  const own = await run(
    "fallback-configured",
    () => new Response("no", { status: 503 }),
    "https://gateway.example",
  );
  assert.deepEqual(own.urls, [
    `https://gateway.example/ipfs/${cid}?format=car`,
  ]);
  assert.ok("error" in own);
  assert.match(own.error.message, /HTTP 503/);
});

test("areOnIpfs believes only the bytes of every root", async () => {
  // A list of packages is a raw block, the root of a CAR is DAG-JSON.
  const text = "a list of packages";
  const list = "bafkreiczfgwwhozp4gkjyaqpujpmeserfidhnmbhmk4ufjpt5dl2sgyw34";
  const root = "baguqeeraiqjw7i2vwntyuekgvulpp2det2kpwt6cd7tx5ayqybqpmhfk76fa";
  let answers: Record<string, () => Response> = {};
  const urls: string[] = [];
  const check = (cids: string[], gateway?: string) => {
    urls.length = 0;
    return areOnIpfs(cids, gateway, {
      retryMs: 1,
      fetch: (async (url: URL) => {
        urls.push(url.href);
        const answer = answers[url.pathname.slice("/ipfs/".length)];
        return answer?.() ?? new Response("not found", { status: 404 });
      }) as typeof fetch,
    });
  };
  answers = {
    [list]: () => new Response(text),
    [root]: () => new Response("{}"),
  };
  assert.equal(await check([list, root]), true);
  assert.deepEqual(urls, [
    `https://ipfs.filebase.io/ipfs/${list}?format=raw`,
    `https://ipfs.filebase.io/ipfs/${root}?format=raw`,
  ]);

  // A gateway that is busy for a moment is asked again.
  let busy = 2;
  answers[list] = () =>
    busy-- > 0 ? new Response("", { status: 429 }) : new Response(text);
  assert.equal(await check([list], "https://gateway.example/"), true);
  assert.equal(urls.length, 3);

  answers[root] = () => new Response("{ }");
  assert.equal(await check([list, root]), false);
  assert.ok(urls.at(-1)!.startsWith("https://ipfs.io/"));
  delete answers[root];
  assert.equal(await check([root, list]), false);
  answers[root] = () => {
    throw Error("no network");
  };
  assert.equal(await check([root]), false);
  assert.equal(await check([]), false);
});

test("requireBaseline enforces timeout, size bounds, truncation checks, and disk bounds with temp cleanup", async (t) => {
  const work = await makeWork(t, "baseline-bounds");
  const cid = "bagubounds000001";
  const { cli } = makeValidateCli(new Map([["never-valid", cid]]));

  let mode:
    | "stall-headers"
    | "stall-stream"
    | "declared-too-big"
    | "chunked-too-big"
    | "empty-200"
    | "truncated" = "stall-headers";

  const gateway = await startGateway(t, (_req, res) => {
    if (mode === "stall-headers") {
      return;
    }
    if (mode === "stall-stream") {
      res.writeHead(200, { "content-type": "application/vnd.ipld.car" });
      res.write("partial-chunk");
      return;
    }
    if (mode === "declared-too-big") {
      res.writeHead(200, {
        "content-type": "application/vnd.ipld.car",
        "content-length": "1024",
      });
      res.end("x".repeat(1024));
      return;
    }
    if (mode === "chunked-too-big") {
      res.writeHead(200, { "content-type": "application/vnd.ipld.car" });
      res.write("a".repeat(60));
      res.write("b".repeat(60));
      res.end();
      return;
    }
    if (mode === "empty-200") {
      res.writeHead(200, { "content-type": "application/vnd.ipld.car" });
      res.end();
      return;
    }
    if (mode === "truncated") {
      res.writeHead(200, {
        "content-type": "application/vnd.ipld.car",
        "content-length": "100",
      });
      res.write("short");
      res.socket?.destroy();
    }
  });

  for (const [m, opts, re] of [
    ["stall-headers", { timeoutMs: 50 }, /timeout/i],
    ["stall-stream", { timeoutMs: 80 }, /timeout/i],
    ["declared-too-big", { maxBytes: 100 }, /max size limit/i],
    ["chunked-too-big", { maxBytes: 100 }, /max size limit/i],
    ["empty-200", {}, /empty CAR/i],
    ["truncated", {}, /terminated|fetch failed/i],
    ["empty-200", { minFreeBytes: Number.MAX_SAFE_INTEGER }, /disk space/i],
  ] as const) {
    mode = m;
    await assert.rejects(
      () => requireBaseline(work, cid, cli, gateway, opts),
      re,
      m,
    );
    assert.deepEqual(await readdir(join(work, "cars")), [], m);
  }
});

test("pruneCars retains retired cars for retentionDays after retirement (not creation), leaves temporary files to GC, and protects keep/unknown/symlinks", async (t) => {
  const DAY = 86_400_000;
  const work = await makeWork(t, "prune");
  const carsDir = join(work, "cars");

  // Missing cars dir is a safe no-op.
  await pruneCars(work, new Set(["baguactive000001"]), 14, 100 * DAY);

  await mkdir(carsDir, { recursive: true });

  const activeCid = "baguactive000001";
  const retiredCid = "baguretired00002";
  const reactivatedCid = "bagureact0000003";
  const symCid = "bagusymlink00004";

  const activePath = join(carsDir, `${activeCid}.car`);
  const retiredPath = join(carsDir, `${retiredCid}.car`);
  const reactivatedPath = join(carsDir, `${reactivatedCid}.car`);
  const symTarget = join(work, "outside.car");
  const symPath = join(carsDir, `${symCid}.car`);
  const unknownFile = join(carsDir, "notes.txt");
  const unknownBadCar = join(carsDir, "bad name.car");
  const unknownDotCar = join(carsDir, ".custom-keep.car");
  const unknownSubdir = join(carsDir, "subdir");
  const crashedTmp = join(carsDir, ".tmp-crashed-123.car");
  const crashedDownload = join(carsDir, ".download-crashed-456.car");
  const symlinkTmp = join(carsDir, ".tmp-symlink.car");

  await writeFile(activePath, "active-car");
  await writeFile(retiredPath, "retired-car");
  await writeFile(reactivatedPath, "reactivated-car");
  await writeFile(symTarget, "outside-target");
  await symlink(symTarget, symPath);
  await writeFile(unknownFile, "keep-unknown");
  await writeFile(unknownBadCar, "keep-bad-name");
  await writeFile(unknownDotCar, "keep-dot-car");
  await mkdir(unknownSubdir);
  await writeFile(crashedTmp, "stale-tmp");
  await writeFile(crashedDownload, "stale-download");
  await symlink(symTarget, symlinkTmp);

  // Backdate file mtime to 90 days before T0 to prove retention uses retirement time, not creation/mtime.
  const t0 = 200 * DAY;
  const oldDate = new Date(t0 - 90 * DAY);
  await utimes(retiredPath, oldDate, oldDate);
  await utimes(reactivatedPath, oldDate, oldDate);

  const prune = (now: number, keep = [activeCid], days = 14) =>
    pruneCars(work, new Set(keep), days, now);

  // At T0: retiredCid and reactivatedCid leave `keep` -> recorded as retired at T0, NOT deleted yet.
  await prune(t0);
  assert.equal(await readFile(activePath, "utf8"), "active-car");
  assert.equal(await readFile(retiredPath, "utf8"), "retired-car");
  assert.equal(await readFile(reactivatedPath, "utf8"), "reactivated-car");
  assert.ok((await lstat(crashedTmp)).isFile());
  assert.ok((await lstat(crashedDownload)).isFile());
  assert.ok((await lstat(symlinkTmp)).isSymbolicLink());

  // Backward clock jump must not delete prematurely.
  await prune(t0 - 5 * DAY);
  assert.equal(await readFile(retiredPath, "utf8"), "retired-car");

  // At T0 + 14 days - 1ms: still retained.
  await prune(t0 + 14 * DAY - 1);
  assert.equal(await readFile(retiredPath, "utf8"), "retired-car");

  // Bring reactivatedCid back into `keep` before expiry; its retirement clock must reset.
  await prune(t0 + 10 * DAY, [activeCid, reactivatedCid]);

  // At T0 + 14 days: retiredCid is pruned, activeCid + reactivatedCid + unknown + symlink survive.
  await prune(t0 + 14 * DAY, [activeCid, reactivatedCid]);
  await assert.rejects(() => lstat(retiredPath), { code: "ENOENT" });
  assert.equal(await readFile(activePath, "utf8"), "active-car");
  assert.equal(await readFile(reactivatedPath, "utf8"), "reactivated-car");
  assert.ok((await lstat(symPath)).isSymbolicLink());
  assert.equal(await readFile(symTarget, "utf8"), "outside-target");
  assert.equal(await readFile(unknownFile, "utf8"), "keep-unknown");
  assert.equal(await readFile(unknownBadCar, "utf8"), "keep-bad-name");
  assert.equal(await readFile(unknownDotCar, "utf8"), "keep-dot-car");
  assert.ok((await lstat(unknownSubdir)).isDirectory());

  // Retire reactivatedCid again at T2 = T0 + 20 days: retained for a fresh 14 days until T2 + 14 days.
  const t2 = t0 + 20 * DAY;
  await prune(t2);
  assert.equal(await readFile(reactivatedPath, "utf8"), "reactivated-car");
  await prune(t2 + 14 * DAY - 1);
  assert.equal(await readFile(reactivatedPath, "utf8"), "reactivated-car");
  await prune(t2 + 14 * DAY);
  await assert.rejects(() => lstat(reactivatedPath), { code: "ENOENT" });

  // Symlink and unknown entries STILL survive even far in the future.
  await prune(t2 + 100 * DAY, [activeCid], 0);
  assert.ok((await lstat(symPath)).isSymbolicLink());
  assert.equal(await readFile(symTarget, "utf8"), "outside-target");
  assert.equal(await readFile(unknownFile, "utf8"), "keep-unknown");
  assert.equal(await readFile(activePath, "utf8"), "active-car");

  // retentionDays === 0 deletes newly retired cars immediately.
  const zeroCid = "baguzero00000005";
  const zeroPath = join(carsDir, `${zeroCid}.car`);
  await writeFile(zeroPath, "zero-ret");
  await prune(t2 + 101 * DAY, [activeCid], 0);
  await assert.rejects(() => lstat(zeroPath), { code: "ENOENT" });

  // Corrupt or symlinked retirement metadata fails closed without deleting cars.
  const metaPath = join(carsDir, ".retired.json");
  await writeFile(metaPath, "{not-json");
  await assert.rejects(() => prune(t2 + 102 * DAY, [], 0));
  assert.equal(await readFile(activePath, "utf8"), "active-car");

  const decoy = join(work, "decoy.json");
  await writeFile(decoy, "{}");
  await rm(metaPath);
  await symlink(decoy, metaPath);
  await assert.rejects(() => prune(t2 + 102 * DAY, [], 0), /regular file/i);
  assert.equal(await readFile(activePath, "utf8"), "active-car");
  assert.ok((await lstat(metaPath)).isSymbolicLink());

  // Rejects invalid arguments, path injection in keep, and symlinked cars dir.
  await assert.rejects(() => prune(t0, ["../escape"]), /Invalid CAR CID/i);
  await assert.rejects(() => prune(t0, [activeCid], -1), /retentionDays/i);
  await assert.rejects(() => prune(Number.NaN), /now/i);

  const symWork = await makeWork(t, "prune-symdir");
  const realDir = join(symWork, "real");
  await mkdir(realDir);
  await symlink(realDir, join(symWork, "cars"));
  await assert.rejects(
    () => pruneCars(symWork, new Set(), 14, t0),
    /regular directory/i,
  );
});

test("a successful validator response for the wrong root cannot promote a CAR", async (t) => {
  const work = await makeWork(t, "unverified");
  const path = join(work, "wrong.car");
  await writeFile(path, "bad");
  await assert.rejects(
    cacheCandidate(work, path, "expected", async () => ({
      ok: true,
      report: { valid: true, root: "other" },
    })),
    /validation failed/,
  );
  assert.deepEqual(await readdir(join(work, "cars")), []);
});

test("packCar keeps a CAR compressed under its CID and localBaseline brings the same bytes back", async (t) => {
  const work = await makeWork(t, "pack");
  const cars = join(work, "cars");
  const output = join(work, "out", "pinal-county.car");
  const cid = "bagupacked";
  const body = '{"parcel_identifier":"100","tax_year":2026}\n'.repeat(50_000);
  await mkdir(cars, { recursive: true });
  await mkdir(dirname(output));
  await writeFile(join(cars, `${cid}.car`), body);
  await link(join(cars, `${cid}.car`), output);
  const { cli } = makeValidateCli(new Map([[body, cid]]));

  await packCar(work, cid, output, cli);
  assert.deepEqual(await readdir(cars), [`${cid}.${sha(cid + body)}.car.zst`]);
  assert.deepEqual(await readdir(dirname(output)), []);
  assert.ok(
    (await stat(join(cars, `${cid}.${sha(cid + body)}.car.zst`))).size <
      body.length / 10,
  );
  assert.ok(await packedBaseline(work, cid, cli));
  assert.deepEqual(await readdir(cars), [`${cid}.${sha(cid + body)}.car.zst`]);

  const path = await localBaseline(work, cid, cli);
  assert.equal(path, join(cars, `${cid}.car`));
  assert.equal(await readFile(path!, "utf8"), body);
  assert.deepEqual(await readdir(cars), [`${cid}.car`]);
});

test("packCar leaves a CAR that the CLI has written compressed as it is", async (t) => {
  const work = await makeWork(t, "pack-compressed");
  const cars = join(work, "cars");
  const cid = "bagucompressed";
  const body = "parcel,2026\n".repeat(200_000);
  const car = join(cars, `${cid}.car`);
  await mkdir(cars);
  await writeFile(car, body);
  assert.equal(await carBytes(car), body.length);
  await packCar(
    work,
    cid,
    join(work, "none"),
    makeValidateCli(new Map([[body, cid]])).cli,
  );
  const [packed] = await readdir(cars);
  await rename(join(cars, packed), car);
  const compressed = await readFile(car);
  assert.equal(await carBytes(car), 3 * 1024 ** 2);
  // Such frames of repeated text would shrink once more.
  assert.ok(zstdCompressSync(compressed).length < compressed.length * 0.8);

  await packCar(
    work,
    cid,
    join(work, "none"),
    makeValidateCli(new Map([[body, cid]])).cli,
  );
  assert.deepEqual(await readdir(cars), [`${cid}.car`]);

  // A build of the same records leaves its base beside it.
  await writeFile(join(cars, packed), compressed);
  await packCar(work, cid, join(work, "none"), makeValidateCli(new Map()).cli);
  await assert.rejects(
    packCar(
      work,
      cid,
      join(work, "none"),
      makeValidateCli(new Map([[body, cid]])).cli,
      AbortSignal.abort(),
    ),
    { name: "AbortError" },
  );
  assert.equal((await readdir(cars)).length, 2);
  await packCar(
    work,
    cid,
    join(work, "none"),
    makeValidateCli(new Map([[body, cid]])).cli,
  );
  assert.deepEqual(await readdir(cars), [`${cid}.car`]);
});

test("after a crash at any point of packing or unpacking a complete CAR is left and used", async (t) => {
  const cid = "bagucrash";
  const body = '{"parcel_identifier":"100","tax_year":2026}\n'.repeat(50_000);
  const { cli } = makeValidateCli(new Map([[body, cid]]));
  const seed = await makeWork(t, "crash-seed");
  await mkdir(join(seed, "cars"));
  await writeFile(join(seed, "cars", `${cid}.car`), body);
  await packCar(seed, cid, join(seed, "none"), cli);
  const packed = await readFile(
    join(seed, "cars", `${cid}.${sha(cid + body)}.car.zst`),
  );
  const uuid = "3f1c1d2e-0000-4000-8000-000000000000";

  for (const [at, files] of Object.entries({
    "while the packed copy is written": {
      [`${cid}.car`]: body,
      [`.tmp-${uuid}.car.zst`]: packed.subarray(0, 100),
    },
    "before the original is deleted": {
      [`${cid}.car`]: body,
      [`${cid}.${sha(cid + body)}.car.zst`]: packed,
    },
    "while the CAR is unpacked": {
      [`${cid}.${sha(cid + body)}.car.zst`]: packed,
      [`.tmp-${uuid}.car`]: body.slice(0, 100),
    },
    "before the unpacked original is complete": {
      [`${cid}.car`]: body.slice(0, 100),
      [`${cid}.${sha(cid + body)}.car.zst`]: packed,
    },
  })) {
    const work = await makeWork(t, "crash");
    const cars = join(work, "cars");
    await mkdir(cars);
    for (const [name, bytes] of Object.entries(files))
      await writeFile(join(cars, name), bytes);
    const path = await localBaseline(work, cid, cli);
    assert.equal(await readFile(path!, "utf8"), body, at);
    await packCar(work, cid, join(work, "none"), cli);
    assert.deepEqual(
      (await readdir(cars)).filter((name) => !name.startsWith(".")),
      [`${cid}.${sha(cid + body)}.car.zst`],
      at,
    );
    assert.ok(await packedBaseline(work, cid, cli), at);
  }
});

test("a damaged packed CAR is reported and never replaces or loses anything", async (t) => {
  const work = await makeWork(t, "damaged");
  const cars = join(work, "cars");
  const cid = "bagudamaged";
  const body = '{"parcel_identifier":"100","tax_year":2026}\n'.repeat(50_000);
  const { cli } = makeValidateCli(new Map([[body, cid]]));
  await mkdir(cars);
  await writeFile(join(cars, `${cid}.car`), body);
  await packCar(work, cid, join(work, "none"), cli);
  const path = join(cars, `${cid}.${sha(cid + body)}.car.zst`);
  const packed = await readFile(path);
  const flipped = Buffer.from(packed);
  flipped[flipped.length >> 1] ^= 0xff;
  // Whole frames in another order, or without the last one, are valid zstd.
  const second = 12 + packed.readUInt32LE(8);
  const third = second + 12 + packed.readUInt32LE(second + 8);
  const swapped = Buffer.concat([
    packed.subarray(second, third),
    packed.subarray(0, second),
    packed.subarray(third),
  ]);
  const short = packed.subarray(0, third);
  // The way a CAR would be packed without frames.
  const plain = zstdCompressSync(body);
  // Some versions of Node ignore the checksum that such a frame no longer names.
  const noSum = Buffer.from(packed);
  noSum[12 + 4] &= ~4;
  const damaged = [
    packed.subarray(0, -10),
    flipped,
    swapped,
    short,
    plain,
    noSum,
  ];
  for (const bytes of damaged) {
    await writeFile(path, bytes);
    assert.equal(await packedBaseline(work, cid, cli), null);
    assert.equal(await localBaseline(work, cid, cli), null);
    assert.deepEqual(await readdir(cars), [
      `${cid}.${sha(cid + body)}.car.zst`,
    ]);
  }
});

test("a packed CAR is read to its end when the disk returns less than asked", async (t) => {
  const work = await makeWork(t, "short-reads");
  const body = "parcel,2026\n".repeat(200_000);
  const { cli } = makeValidateCli(new Map([[body, "bagushort"]]));
  await mkdir(join(work, "cars"));
  await writeFile(join(work, "cars", "bagushort.car"), body);
  await packCar(work, "bagushort", join(work, "none"), cli);
  const file = await open(work);
  const handle = Object.getPrototypeOf(file);
  await file.close();
  const read = handle.read;
  t.mock.method(
    handle,
    "read",
    function (
      this: unknown,
      to: Buffer,
      offset: number,
      n: number,
      at: number,
    ) {
      return read.call(this, to, offset, Math.ceil(n / 2), at);
    },
  );
  const path = await localBaseline(work, "bagushort", cli);
  assert.equal(await readFile(path!, "utf8"), body);
});

test("no frame of a packed CAR holds nothing", async (t) => {
  const work = await makeWork(t, "no-empty-frame");
  const car = join(work, "baguempty.car");
  const to = join(work, "to.zst");
  // This gives a frame that ends where the 16 KB output buffer of zlib ends.
  await writeFile(car, randomBytes(16_370));
  await once(fork("src/pack-car.ts", ["pack", car, to]), "message");
  assert.equal((await stat(to)).size, 12 + 16_384);
});

test("a CAR of any size is packed in frames that can be read one by one", async (t) => {
  const MB = 2 ** 20;
  const cid = "baguframes";
  const source = "parcel,2026\n".repeat(300_000);
  for (const size of [1, MB - 1, MB, MB + 1, 2 * MB, 2.5 * MB]) {
    const work = await makeWork(t, "frames");
    // One byte alone does not get smaller, so the CAR is packed directly.
    const body = source.slice(0, size);
    const car = join(work, `${cid}.car`);
    const to = join(work, "to.zst");
    await writeFile(car, body);
    const child = fork("src/pack-car.ts", ["pack", car, to]);
    const [sha256] = await once(child, "message");
    assert.equal(sha256, sha(cid + body));

    const packed = await readFile(to);
    let at = 0;
    let read = "";
    for (; at < packed.length; at += 12 + packed.readUInt32LE(at + 8)) {
      assert.equal(packed.readUInt32LE(at), 0x184d2a50);
      assert.equal(packed.readUInt32LE(at + 4), 4);
      const end = at + 12 + packed.readUInt32LE(at + 8);
      const piece = zstdDecompressSync(packed.subarray(at + 12, end));
      assert.equal(piece.length, Math.min(MB, size - read.length));
      read += piece;
    }
    assert.equal(at, packed.length);
    assert.equal(read, body);

    const out = join(work, "out.car");
    const min = { path: out, minFreeBytes: 0 };
    await readPacked({ cid, sha256, path: to }, min);
    assert.equal(await readFile(out, "utf8"), body);
    // Whatever is cut off at the end, it is noticed.
    for (const cut of [1, 4, 5, packed.length - 12, packed.length]) {
      await writeFile(to, packed.subarray(0, packed.length - cut));
      await assert.rejects(readPacked({ cid, sha256, path: to }), DamagedCar);
    }
  }
});

test("cachedCarIntact proves a raw or packed CAR and reads a damaged one just once", async (t) => {
  const work = await makeWork(t, "intact");
  const cars = join(work, "cars");
  const cid = "baguintact";
  const body = "parcel,2026\n".repeat(100_000);
  const known = makeValidateCli(new Map([[body, cid]]));
  let checks = 0;
  const cli: typeof known.cli = (...args) => {
    checks++;
    return known.cli(...args);
  };
  const intact = () => cachedCarIntact(work, cid, cli);
  assert.equal(await intact(), false);

  const car = join(cars, `${cid}.car`);
  await writeFile(car, "torn");
  // An error of the CLI says nothing about the CAR, nor does a full disk.
  const full = { error_kind: "insufficient_disk_space", available_bytes: 1 };
  await assert.rejects(
    cachedCarIntact(work, cid, async () => ({ ok: false, report: full })),
    NoSpace,
  );
  await assert.rejects(
    cachedCarIntact(work, cid, () => Promise.reject(Error("timeout"))),
    /timeout/,
  );
  assert.equal(await intact(), false);
  assert.equal(await intact(), false);
  assert.equal(checks, 1);
  await writeFile(car, body);
  assert.equal(await intact(), true);
  assert.equal(checks, 2);

  await packCar(work, cid, join(work, "none"), cli);
  checks = 0;
  assert.equal(await intact(), true);
  const [name] = await readdir(cars);
  await writeFile(car, "torn");
  assert.equal(await intact(), true);
  assert.equal(checks, 3);
  await rm(car);
  checks = 0;
  await writeFile(join(cars, name), "torn");
  assert.equal(await intact(), false);
  assert.equal(await intact(), false);
  assert.equal(checks, 1);
  assert.deepEqual(await readdir(cars), [name]);
});

test("packCar leaves a CAR alone that does not get smaller", async (t) => {
  const work = await makeWork(t, "random");
  await mkdir(join(work, "cars"));
  const path = join(work, "cars", "bagurandom.car");
  await writeFile(path, randomBytes(3_000_000));
  await packCar(work, "bagurandom", join(work, "none"), async () => {
    throw Error("no need to check it");
  });
  assert.deepEqual(await readdir(dirname(path)), ["bagurandom.car"]);
});

test("the unpack command brings every packed CAR back for an older release", async (t) => {
  const root = await makeWork(t, "unpack-all");
  const body = "parcel,2026\n".repeat(100_000);
  const { cli } = makeValidateCli(new Map([[body, "baguone"]]));
  const cars = ["04021/tax", "06037/county"].map((g) => join(root, g, "cars"));
  for (const dir of cars) {
    await mkdir(dir, { recursive: true });
    await writeFile(join(dir, "baguone.car"), body);
    await packCar(dirname(dir), "baguone", join(root, "none"), cli);
    assert.deepEqual(await readdir(dir), [
      `baguone.${sha("baguone" + body)}.car.zst`,
    ]);
  }
  const unpack = (from = root) =>
    promisify(execFile)(process.execPath, ["src/pack-car.ts", "unpack", from]);
  assert.match((await unpack()).stdout, /No CAR is packed/);
  // The wrong folder is not taken for one without packed CARs.
  await assert.rejects(unpack(cars[0]), /No <county>\/<group>\/cars folder/);
  // A copy with the name of another CAR or a broken name stays, and is reported.
  const packed = zstdCompressSync(body);
  const wrong = [
    `baguother.${sha("baguone" + body)}.car.zst`,
    `baguone.${"a".repeat(63)}.car.zst`,
  ];
  await writeFile(join(cars[0], "baguother.car"), "other");
  for (const name of wrong) {
    await writeFile(join(cars[0], name), packed);
    await assert.rejects(unpack(), (error: { stderr: string }) =>
      error.stderr.includes("Still packed: " + join(cars[0], name)),
    );
    await rm(join(cars[0], name));
  }
  assert.equal(await readFile(join(cars[0], "baguother.car"), "utf8"), "other");
  await rm(join(cars[0], "baguother.car"));
  for (const dir of cars) {
    assert.deepEqual(await readdir(dir), ["baguone.car"]);
    assert.equal(await readFile(join(dir, "baguone.car"), "utf8"), body);
  }
  const torn = `bagutorn.${sha(body)}.car.zst`;
  await writeFile(join(cars[0], torn), "torn");
  // Neither a link nor what lies behind one is touched.
  const outside = await makeWork(t, "outside");
  await mkdir(join(outside, "tax", "cars"), { recursive: true });
  await writeFile(
    join(outside, "tax", "cars", `baguone.${sha("baguone" + body)}.car.zst`),
    "x",
  );
  await symlink(outside, join(root, "12105"));
  await assert.rejects(unpack(), /Still packed.*bagutorn/);
  await rename(join(cars[0], torn), join(outside, torn));
  await assert.rejects(
    unpack(),
    (error: { stdout: string; stderr: string }) =>
      error.stderr.includes("a link: " + join(root, "12105")) &&
      !error.stdout.includes("No CAR is packed"),
  );
  await rename(join(outside, torn), join(cars[0], torn));
  assert.equal((await readdir(join(outside, "tax", "cars"))).length, 1);
  assert.deepEqual((await readdir(cars[0])).sort(), [
    "baguone.car",
    `bagutorn.${sha(body)}.car.zst`,
  ]);
});

test("a damaged packed CAR leaves no file that appears after the clean-up", async (t) => {
  const work = await makeWork(t, "late-open");
  const path = join(work, "torn.car.zst");
  const to = join(work, "unpacked.car");
  await writeFile(path, "torn");
  // A busy disk can create the output later than it reads the damaged frame.
  const slow = fs.open as (...args: unknown[]) => void;
  t.mock.method(fs, "open", (...args: unknown[]) =>
    setTimeout(() => slow(...args), 50),
  );
  await assert.rejects(
    readPacked(
      { cid: "bagutorn", sha256: "", path },
      { path: to, minFreeBytes: 0 },
    ),
    DamagedCar,
  );
  await rm(to, { force: true });
  await sleep(200);
  assert.deepEqual(await readdir(work), ["torn.car.zst"]);
});

test("packCar never packs a damaged CAR over the good packed copy", async (t) => {
  const work = await makeWork(t, "damaged-raw");
  const cars = join(work, "cars");
  const cid = "bagugood";
  const body = '{"parcel_identifier":"100","tax_year":2026}\n'.repeat(50_000);
  const { cli } = makeValidateCli(new Map([[body, cid]]));
  await mkdir(cars);
  const car = join(cars, `${cid}.car`);
  await writeFile(car, body);
  await packCar(work, cid, join(work, "none"), cli);
  await writeFile(car, body.replace("2026", "1999"));
  await packCar(work, cid, join(work, "none"), cli);
  await rm(car);
  assert.equal(
    await readFile((await localBaseline(work, cid, cli))!, "utf8"),
    body,
  );
});

test("unpacking stops before it uses the space to keep free", async (t) => {
  const work = await makeWork(t, "full");
  const cid = "bagufull";
  const body = "parcel,2026\n".repeat(100_000);
  const { cli } = makeValidateCli(new Map([[body, cid]]));
  await mkdir(join(work, "cars"));
  await writeFile(join(work, "cars", `${cid}.car`), body);
  await packCar(work, cid, join(work, "none"), cli);
  await assert.rejects(
    localBaseline(work, cid, cli, { minFreeBytes: 1e18 }),
    NoSpace,
  );
  assert.deepEqual(await readdir(join(work, "cars")), [
    `${cid}.${sha(cid + body)}.car.zst`,
  ]);
});

test("packing ends with the attempt that asked for it", async (t) => {
  const work = await makeWork(t, "aborted");
  const cid = "baguaborted";
  const body = "parcel,2026\n".repeat(100_000);
  const { cli } = makeValidateCli(new Map([[body, cid]]));
  await mkdir(join(work, "cars"));
  await writeFile(join(work, "cars", `${cid}.car`), body);
  await assert.rejects(
    packCar(work, cid, join(work, "none"), cli, AbortSignal.abort()),
  );
  assert.deepEqual(await readdir(join(work, "cars")), [`${cid}.car`]);
});

test("a CAR stays as it is if no process can be started to pack it", async (t) => {
  const work = await makeWork(t, "no-process");
  const cid = "bagunofork";
  const body = "parcel,2026\n".repeat(100_000);
  const { cli } = makeValidateCli(new Map([[body, cid]]));
  await mkdir(join(work, "cars"));
  await writeFile(join(work, "cars", `${cid}.car`), body);
  const node = process.execPath;
  process.execPath = join(work, "no-node");
  t.after(() => (process.execPath = node));
  await assert.rejects(packCar(work, cid, join(work, "none"), cli), /ENOENT/);
  assert.deepEqual(await readdir(join(work, "cars")), [`${cid}.car`]);
});
