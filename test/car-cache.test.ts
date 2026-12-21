import assert from "node:assert/strict";
import {
  createServer,
  type IncomingMessage,
  type ServerResponse,
} from "node:http";
import type { AddressInfo } from "node:net";
import {
  lstat,
  mkdir,
  mkdtemp,
  readdir,
  readFile,
  rm,
  stat,
  symlink,
  utimes,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { test, type TestContext } from "node:test";
import {
  cacheCandidate,
  pruneCars,
  requireBaseline,
} from "../src/car-cache.ts";
import type { Cli } from "../src/mortgage-publish.ts";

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
    const expectedRoot = args[rootIdx + 1];
    const body = await readFile(carPath, "utf8");
    const actualRoot = expectedByContent.get(body);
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

test("cacheCandidate validates via CLI, hardlinks into work/cars/<cid>.car, survives transient out removal, and is idempotent", async (t) => {
  const work = await makeWork(t, "cache-ok");
  const out = join(work, "out");
  const car = join(out, "pinal-county.car");
  const cid = "bagu1234567890abcdef";
  const carBytes = "car-payload-v1";
  await rm(out, { recursive: true, force: true });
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

  const resolved = await requireBaseline(
    work,
    cid,
    cli,
    "https://gateway.example",
    { fetch: neverFetch },
  );
  assert.equal(resolved, join(work, "cars", `${cid}.car`));
  assert.equal(fetchCalls, 0);
  assert.deepEqual(
    calls.map((call) => call.slice(0, 4)),
    [["validate", join(work, "cars", `${cid}.car`), "--expected-root", cid]],
  );

  // Rejects path injection CIDs.
  await assert.rejects(
    () =>
      requireBaseline(work, "../etc/passwd", cli, "https://gateway.example", {
        fetch: neverFetch,
      }),
    /Invalid CAR CID/i,
  );

  // Rejects symlinked cached CAR without replacing or following it.
  const symCid = "bagusymbaseline1";
  const symPath = join(work, "cars", `${symCid}.car`);
  await symlink(car, symPath);
  await assert.rejects(
    () =>
      requireBaseline(work, symCid, cli, "https://gateway.example", {
        fetch: neverFetch,
      }),
    /regular file/i,
  );
  assert.ok((await lstat(symPath)).isSymbolicLink());
  assert.equal(fetchCalls, 0);
});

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

test("requireBaseline streams missing or corrupt CAR from IPFS gateway, validates before commit, and rejects bad responses", async (t) => {
  const work = await makeWork(t, "baseline-gateway");
  const cid = "bagugateway00001";
  const validBytes = "streamed-valid-car-bytes";
  const requests: string[] = [];
  let mode: "ok" | "wrong-content" | "not-found" | "no-content" = "ok";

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

  // Corrupt cached regular file is repaired from gateway after validation.
  await writeFile(path, "corrupted-local-car");
  const repaired = await requireBaseline(work, cid, cli, gateway);
  assert.equal(repaired, path);
  assert.equal(await readFile(path, "utf8"), validBytes);
  assert.equal(requests.length, 2);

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

  // Default gateway is https://ipfs.io.
  const seenUrls: string[] = [];
  const defaultWork = await makeWork(t, "baseline-default-gw");
  const fakeFetch: typeof fetch = async (input) => {
    seenUrls.push(String(input));
    return new Response(validBytes, { status: 200 });
  };
  await requireBaseline(defaultWork, cid, cli, undefined, { fetch: fakeFetch });
  assert.deepEqual(seenUrls, [`https://ipfs.io/ipfs/${cid}?format=car`]);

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
      // Never sends headers until connection closes.
      return;
    }
    if (mode === "stall-stream") {
      res.writeHead(200, { "content-type": "application/vnd.ipld.car" });
      res.write("partial-chunk");
      // Never ends.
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

  // 1. Timeout waiting for headers.
  mode = "stall-headers";
  await assert.rejects(
    () => requireBaseline(work, cid, cli, gateway, { timeoutMs: 50 }),
    /Timed out/i,
  );
  assert.deepEqual(await readdir(join(work, "cars")), []);

  // 2. Timeout mid-stream.
  mode = "stall-stream";
  await assert.rejects(
    () => requireBaseline(work, cid, cli, gateway, { timeoutMs: 80 }),
    /Timed out/i,
  );
  assert.deepEqual(await readdir(join(work, "cars")), []);

  // 3. Declared Content-Length > maxBytes.
  mode = "declared-too-big";
  await assert.rejects(
    () => requireBaseline(work, cid, cli, gateway, { maxBytes: 100 }),
    /max size limit/i,
  );
  assert.deepEqual(await readdir(join(work, "cars")), []);

  // 4. Chunked stream exceeding maxBytes without Content-Length.
  mode = "chunked-too-big";
  await assert.rejects(
    () => requireBaseline(work, cid, cli, gateway, { maxBytes: 100 }),
    /max size limit/i,
  );
  assert.deepEqual(await readdir(join(work, "cars")), []);

  // 5. Empty 200 response.
  mode = "empty-200";
  await assert.rejects(
    () => requireBaseline(work, cid, cli, gateway),
    /empty CAR/i,
  );
  assert.deepEqual(await readdir(join(work, "cars")), []);

  // 6. Truncated stream (fewer bytes than Content-Length).
  mode = "truncated";
  await assert.rejects(
    () => requireBaseline(work, cid, cli, gateway),
    /Truncated|terminated|fetch failed/i,
  );
  assert.deepEqual(await readdir(join(work, "cars")), []);

  // 6b. Truncated stream that closes cleanly with mismatched Content-Length.
  await assert.rejects(
    () =>
      requireBaseline(work, cid, cli, gateway, {
        fetch: async () =>
          new Response("short", {
            status: 200,
            headers: { "content-length": "100" },
          }),
      }),
    /Truncated CAR download/i,
  );
  assert.deepEqual(await readdir(join(work, "cars")), []);

  // 7. Insufficient disk space bound.
  mode = "empty-200";
  await assert.rejects(
    () =>
      requireBaseline(work, cid, cli, gateway, {
        minFreeBytes: Number.MAX_SAFE_INTEGER,
      }),
    /Insufficient disk space/i,
  );
  assert.deepEqual(await readdir(join(work, "cars")), []);
});

test("pruneCars retains retired cars for retentionDays after retirement (not creation) and protects keep, unknown, and symlinks", async (t) => {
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
  const unknownDotCar = join(carsDir, ".tmp-leftover.car");
  const unknownSubdir = join(carsDir, "subdir");

  await writeFile(activePath, "active-car");
  await writeFile(retiredPath, "retired-car");
  await writeFile(reactivatedPath, "reactivated-car");
  await writeFile(symTarget, "outside-target");
  await symlink(symTarget, symPath);
  await writeFile(unknownFile, "keep-unknown");
  await writeFile(unknownBadCar, "keep-bad-name");
  await writeFile(unknownDotCar, "keep-dot-car");
  await mkdir(unknownSubdir);

  // Backdate file mtime to 90 days before T0 to prove retention uses retirement time, not creation/mtime.
  const t0 = 200 * DAY;
  const oldDate = new Date(t0 - 90 * DAY);
  await utimes(retiredPath, oldDate, oldDate);
  await utimes(reactivatedPath, oldDate, oldDate);

  // At T0: retiredCid and reactivatedCid leave `keep` -> recorded as retired at T0, NOT deleted yet.
  await pruneCars(work, new Set([activeCid]), 14, t0);
  assert.equal(await readFile(activePath, "utf8"), "active-car");
  assert.equal(await readFile(retiredPath, "utf8"), "retired-car");
  assert.equal(await readFile(reactivatedPath, "utf8"), "reactivated-car");

  // At T0 + 14 days - 1ms: still retained.
  await pruneCars(work, new Set([activeCid]), 14, t0 + 14 * DAY - 1);
  assert.equal(await readFile(retiredPath, "utf8"), "retired-car");

  // Bring reactivatedCid back into `keep` before expiry; its retirement clock must reset.
  await pruneCars(
    work,
    new Set([activeCid, reactivatedCid]),
    14,
    t0 + 10 * DAY,
  );

  // At T0 + 14 days: retiredCid is pruned, activeCid + reactivatedCid + unknown + symlink survive.
  await pruneCars(
    work,
    new Set([activeCid, reactivatedCid]),
    14,
    t0 + 14 * DAY,
  );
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
  await pruneCars(work, new Set([activeCid]), 14, t2);
  assert.equal(await readFile(reactivatedPath, "utf8"), "reactivated-car");
  await pruneCars(work, new Set([activeCid]), 14, t2 + 14 * DAY - 1);
  assert.equal(await readFile(reactivatedPath, "utf8"), "reactivated-car");
  await pruneCars(work, new Set([activeCid]), 14, t2 + 14 * DAY);
  await assert.rejects(() => lstat(reactivatedPath), { code: "ENOENT" });

  // Symlink and unknown entries STILL survive even far in the future.
  await pruneCars(work, new Set([activeCid]), 0, t2 + 100 * DAY);
  assert.ok((await lstat(symPath)).isSymbolicLink());
  assert.equal(await readFile(symTarget, "utf8"), "outside-target");
  assert.equal(await readFile(unknownFile, "utf8"), "keep-unknown");
  assert.equal(await readFile(activePath, "utf8"), "active-car");

  // retentionDays === 0 deletes newly retired cars immediately.
  const zeroCid = "baguzero00000005";
  const zeroPath = join(carsDir, `${zeroCid}.car`);
  await writeFile(zeroPath, "zero-ret");
  await pruneCars(work, new Set([activeCid]), 0, t2 + 101 * DAY);
  await assert.rejects(() => lstat(zeroPath), { code: "ENOENT" });

  // Rejects invalid arguments, path injection in keep, and symlinked cars dir / metadata.
  await assert.rejects(
    () => pruneCars(work, new Set(["../escape"]), 14, t0),
    /Invalid CAR CID/i,
  );
  await assert.rejects(
    () => pruneCars(work, new Set([activeCid]), -1, t0),
    /retentionDays/i,
  );
  await assert.rejects(
    () => pruneCars(work, new Set([activeCid]), 14, Number.NaN),
    /now/i,
  );

  const symWork = await makeWork(t, "prune-symdir");
  const realDir = join(symWork, "real");
  await mkdir(realDir);
  await symlink(realDir, join(symWork, "cars"));
  await assert.rejects(
    () => pruneCars(symWork, new Set(), 14, t0),
    /regular directory/i,
  );
});

test("re-activating a retired CID via cacheCandidate/requireBaseline resets retirement age and corrupt/symlinked metadata fails closed", async (t) => {
  const DAY = 86_400_000;
  const work = await makeWork(t, "reactivate-meta");
  const out = join(work, "out");
  await mkdir(out, { recursive: true });
  const cidA = "bagureset0000001";
  const cidB = "bagureset0000002";
  const carA = join(out, "a.car");
  const carB = join(out, "b.car");
  await writeFile(carA, "bytes-a");
  await writeFile(carB, "bytes-b");
  const { cli } = makeValidateCli(
    new Map([
      ["bytes-a", cidA],
      ["bytes-b", cidB],
    ]),
  );

  await cacheCandidate(work, carA, cidA, cli);
  await cacheCandidate(work, carB, cidB, cli);

  const t0 = 100 * DAY;
  // Retire both at T0.
  await pruneCars(work, new Set(), 14, t0);

  // Backward clock jump must not delete prematurely.
  await pruneCars(work, new Set(), 14, t0 - 5 * DAY);
  assert.equal(
    await readFile(join(work, "cars", `${cidA}.car`), "utf8"),
    "bytes-a",
  );

  // Re-cache cidA and requireBaseline cidB at T0 + 10 days -> clears stale retirement timestamps.
  await cacheCandidate(work, carA, cidA, cli);
  await requireBaseline(work, cidB, cli);

  // At T0 + 14 days, neither should be deleted because their retirement clock starts fresh now.
  await pruneCars(work, new Set(), 14, t0 + 14 * DAY);
  assert.equal(
    await readFile(join(work, "cars", `${cidA}.car`), "utf8"),
    "bytes-a",
  );
  assert.equal(
    await readFile(join(work, "cars", `${cidB}.car`), "utf8"),
    "bytes-b",
  );

  // At T0 + 28 days, both expire and are pruned.
  await pruneCars(work, new Set(), 14, t0 + 28 * DAY);
  await assert.rejects(() => lstat(join(work, "cars", `${cidA}.car`)), {
    code: "ENOENT",
  });
  await assert.rejects(() => lstat(join(work, "cars", `${cidB}.car`)), {
    code: "ENOENT",
  });

  // Corrupt metadata fails closed without deleting cached CARs.
  await cacheCandidate(work, carA, cidA, cli);
  const metaPath = join(work, "cars", ".retired.json");
  await writeFile(metaPath, "{not-valid-json");
  await assert.rejects(
    () => pruneCars(work, new Set(), 0, t0 + 30 * DAY),
    /Corrupt/i,
  );
  assert.equal(
    await readFile(join(work, "cars", `${cidA}.car`), "utf8"),
    "bytes-a",
  );

  // Symlinked metadata fails closed without following or deleting.
  const decoy = join(work, "decoy.json");
  await writeFile(decoy, JSON.stringify({ version: 1, retiredAt: {} }));
  await rm(metaPath);
  await symlink(decoy, metaPath);
  await assert.rejects(
    () => pruneCars(work, new Set(), 0, t0 + 30 * DAY),
    /regular file/i,
  );
  assert.equal(
    await readFile(join(work, "cars", `${cidA}.car`), "utf8"),
    "bytes-a",
  );
  assert.ok((await lstat(metaPath)).isSymbolicLink());

  // Empty work directory path is rejected.
  await assert.rejects(
    () => cacheCandidate("  ", carA, cidA, cli),
    /work directory/i,
  );
  await assert.rejects(() => requireBaseline("", cidA, cli), /work directory/i);
  await assert.rejects(
    () => pruneCars("", new Set(), 14, t0),
    /work directory/i,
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
