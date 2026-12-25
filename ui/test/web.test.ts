import { NodeServices } from "@effect/platform-node";
import { setTimeout as sleep } from "node:timers/promises";
import assert from "node:assert/strict";
import { once } from "node:events";
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  statSync,
  writeFileSync,
} from "node:fs";
import { X509Certificate } from "node:crypto";
import { createServer, request, type IncomingHttpHeaders } from "node:http";
import { connect } from "node:http2";
import { request as secureRequest } from "node:https";
import { isIPv4, type AddressInfo } from "node:net";
import { syncBuiltinESMExports } from "node:module";
import fsPromises from "node:fs/promises";
import { networkInterfaces, tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { test, type TestContext } from "node:test";
import { Effect, Fiber, Layer, ManagedRuntime, Stream } from "effect";
import { Zip } from "effect/encoding";
import { TestClock } from "effect/testing";
import type { Knobs, RawFile, Session } from "../shared/contract.ts";
import type { ImportFile, Refusal } from "../shared/requests.ts";
import { lanOf } from "../server/access.ts";
import type { Refused } from "../server/api.ts";
import { Control } from "../server/control.ts";
import { Env } from "../server/env.ts";
import { Fleet } from "../server/fleet.ts";
import { History } from "../server/history.ts";
import { Live } from "../server/live.ts";
import { Restate, RestateError } from "../server/restate.ts";
import { web } from "../server/web.ts";

const CONFIG = "nodeId: n1\nstorage: {provider: filesystem, root: /data}\n";
const county = (more: string) =>
  `state: FL\ndataGroups: [Permit]\n# Ask before raising.\nsources:\n${more}`;
const PINELLAS = county(
  "  permits: {site: dep, pacing: {concurrency: 1, minGapMs: 900}}\n",
);
const VOLUSIA = county(
  "  coastal: {site: dep, pacing: {concurrency: 2, minGapMs: 900}}\n",
);

/** Whatever an endpoint may answer, for reading in an assertion. */
type Reply = Refusal &
  Session &
  RawFile &
  Knobs & {
    counties: Record<string, string>;
    files: ImportFile[];
    etag: string;
  };

const freePort = async () => {
  const probe = createServer().listen(0, "127.0.0.1");
  await once(probe, "listening");
  const { port } = probe.address() as AddressInfo;
  probe.close();
  await once(probe, "close");
  return port;
};

/** A dashboard on a real port, beside a node that answers as it is told. */
async function start(
  t: TestContext,
  { readOnly = false, publicPort = 0, tlsPort = 0 } = {},
) {
  const root = mkdtempSync(join(tmpdir(), "dashboard-"));
  t.after(() => rmSync(root, { recursive: true }));
  mkdirSync(join(root, "counties"));
  mkdirSync(join(root, "page/assets"), { recursive: true });
  writeFileSync(join(root, "page/index.html"), "<title>Miner</title>");
  writeFileSync(join(root, "page/assets/app-1.js"), "let a = 1;".repeat(500));
  const path = (name: string) =>
    join(root, name ? `counties/${name}.yaml` : "config.yaml");
  writeFileSync(path(""), CONFIG);
  writeFileSync(path("pinellas"), PINELLAS);
  writeFileSync(path("volusia"), VOLUSIA);
  const applied = {
    nodeId: "n1",
    storage: { provider: "filesystem", root: "/data" },
    counties: {
      pinellas: {
        state: "FL",
        dataGroups: ["Permit"],
        sources: {
          permits: { site: "dep", pacing: { concurrency: 1, minGapMs: 900 } },
        },
        enabled: true,
      },
      volusia: {
        state: "FL",
        dataGroups: ["Permit"],
        sources: {
          coastal: { site: "dep", pacing: { concurrency: 2, minGapMs: 900 } },
        },
        enabled: true,
      },
    },
  };
  writeFileSync(join(root, "config.applied.json"), JSON.stringify(applied));

  const node = {
    calls: [] as { path: string; body: string; seen: string }[],
    status: 200,
    answer: {} as object,
  };
  const ingress = createServer(async (req, res) => {
    let body = "";
    for await (const chunk of req) body += chunk;
    node.calls.push({
      path: req.url!,
      body,
      seen: readFileSync(path("pinellas"), "utf8"),
    });
    res.writeHead(node.status, { "content-type": "application/json" });
    res.end(JSON.stringify(node.answer));
  }).listen(0, "127.0.0.1");
  await once(ingress, "listening");
  t.after(() => ingress.close());
  const nodePort = (ingress.address() as AddressInfo).port;

  const env = {
    root,
    config: path(""),
    data: join(root, "data"),
    own: join(root, "own"),
    admin: "http://127.0.0.1:1",
    ingress: `http://127.0.0.1:${nodePort}`,
    workerPort: nodePort,
    port: await freePort(),
    publicPort,
    tlsPort,
    readOnly,
    version: "test",
  };
  const runtime = ManagedRuntime.make(
    web(join(root, "page")).pipe(
      Layer.provide(Layer.mergeAll(History.layer, Fleet.layer)),
      Layer.provideMerge(Live.layer),
      Layer.provide(Restate.layer),
      Layer.provide(Layer.succeed(Env, env)),
      Layer.provide(NodeServices.layer),
    ),
  );
  await runtime.runPromise(Effect.void);
  t.after(() => runtime.dispose());

  const ask = (
    method: string,
    url: string,
    body?: unknown,
    headers: Record<string, string> = {},
  ) =>
    new Promise<{
      status: number;
      headers: IncomingHttpHeaders;
      bytes: Buffer;
      json: Reply;
    }>((resolve, reject) => {
      const req = request(
        {
          host: "127.0.0.1",
          port: env.port,
          method,
          path: url,
          agent: false,
          headers: {
            host: "miner.localhost",
            origin: "http://miner.localhost",
            ...(body === undefined
              ? {}
              : { "content-type": "application/json" }),
            ...headers,
          },
        },
        async (res) => {
          const chunks: Buffer[] = [];
          for await (const chunk of res) chunks.push(chunk);
          const bytes = Buffer.concat(chunks);
          const type = res.headers["content-type"] ?? "";
          resolve({
            status: res.statusCode!,
            headers: res.headers,
            bytes,
            json: type.includes("json") ? JSON.parse(bytes.toString()) : {},
          });
        },
      );
      req.once("error", reject);
      req.end(
        body === undefined || body instanceof Uint8Array
          ? body
          : JSON.stringify(body),
      );
    });
  const text = (name: string) => readFileSync(path(name), "utf8");
  const etag = async (name: string): Promise<string> =>
    (await ask("GET", `/api/config/raw?name=${name}`)).json.etag;
  const live = await runtime.runPromise(Live);
  return { ask, node, text, path, etag, root, live, port: env.port };
}

const zip = (entries: Zip.ContentEntry[]) =>
  Effect.runPromise(
    Stream.fromIterable(entries).pipe(
      Stream.pipeThroughChannel(Zip.encode()),
      Stream.runCollect,
      Effect.map((chunks) => Buffer.concat([...chunks])),
    ),
  );

test("each change reaches the page at once, packed or not", async (t) => {
  const { live, port } = await start(t);
  const set = (id: string) =>
    Effect.runPromise(
      live.set("node", { id } as Parameters<typeof live.set<"node">>[1]),
    );
  for (const packing of ["identity", "gzip", "gzip, deflate, br, zstd"]) {
    await set("first");
    const { body, headers } = await fetch(`http://127.0.0.1:${port}/api/live`, {
      headers: { "accept-encoding": packing },
      signal: AbortSignal.timeout(5_000),
    });
    assert.equal(
      headers.get("content-encoding"),
      packing === "identity" ? null : packing === "gzip" ? "gzip" : "br",
    );
    const reader = body!.pipeThrough(new TextDecoderStream()).getReader();
    const next = async (): Promise<string> => {
      const { value } = await reader.read();
      return value === ":\n\n" ? next() : value!;
    };
    assert.match(await next(), /event: node\ndata: .*first/);
    await set("second");
    assert.match(await next(), /second/);
    await reader.cancel();
    // Work that costs something stops soon after the visitor has gone.
    for (let i = 0; i < 40 && Effect.runSync(live.watched); i++)
      await sleep(50);
    assert.equal(Effect.runSync(live.watched), false, packing);
  }
});

test("serves the page to this computer and nothing to a foreign site", async (t) => {
  const { ask } = await start(t);
  const page = await ask("GET", "/counties/pinellas", undefined, {
    accept: "text/html",
  });
  assert.equal(page.bytes.toString(), "<title>Miner</title>");
  assert.equal(page.headers["cache-control"], "no-store");
  assert.match(
    String(page.headers["content-security-policy"]),
    /default-src 'self'.*frame-ancestors 'none'/,
  );
  const asset = await ask("GET", "/assets/app-1.js", undefined, {
    "accept-encoding": "gzip",
  });
  assert.match(asset.headers["cache-control"]!, /immutable/);
  assert.equal(asset.headers["content-encoding"], "gzip");
  assert.equal((await ask("GET", "/api/nope")).status, 404);

  for (const url of ["/", "/api/session", "/api/live", "/nothing"])
    assert.equal(
      (await ask("GET", url, undefined, { host: "evil.com" })).status,
      403,
      url,
    );
  const command = { action: "stop", counties: ["pinellas"] };
  const foreign = await ask("POST", "/api/counties/command", command, {
    origin: "http://evil.com",
  });
  assert.equal(foreign.status, 403);
  const session = async (headers: Record<string, string>) =>
    (await ask("GET", "/api/session", undefined, headers)).json;
  const { addresses, ...me } = await session({});
  assert.deepEqual(me, {
    who: "This computer",
    via: "here",
    canChange: true,
    reason: null,
  });
  assert.match(addresses.here, /^http:\/\/[a-z\d-]+\.localhost:\d+$/);
  // Nothing but this computer's own port is open.
  assert.equal(addresses.network, undefined);
  assert.equal((await ask("GET", "/api/miner.crt")).status, 404);
});

test("a visitor through Tailscale Serve looks until the list names them", async (t) => {
  const { ask, node, root } = await start(t);
  const bob = {
    "x-forwarded-for": "100.64.0.9",
    "tailscale-user-login": "bob@example.com",
  };
  const command = { action: "stop", counties: ["pinellas"] };
  const session = await ask("GET", "/api/session", undefined, bob);
  assert.equal(session.json.canChange, false);
  assert.match(session.json.reason!, /access\.json/);
  assert.equal(session.json.reason!.includes("/"), false, "a folder");
  for (const secret of ["publicIp", "tailnet", "tailnetIp"])
    assert.equal(secret in session.json.addresses, false, secret);
  for (const [method, url, body] of [
    ["POST", "/api/counties/command", command],
    ["GET", "/api/config/raw?name=pinellas"],
    ["GET", "/api/config/knobs?name=pinellas"],
    ["GET", "/api/config/export"],
  ] as const)
    assert.equal((await ask(method, url, body, bob)).status, 403, url);
  assert.equal(node.calls.length, 0);

  writeFileSync(join(root, "own/access.json"), '{"allow":["bob@example.com"]}');
  node.answer = { counties: { pinellas: { state: "stopped" } } };
  const done = await ask("POST", "/api/counties/command", command, bob);
  assert.deepEqual(done.json, { counties: { pinellas: "stopped" } });
  assert.equal(node.calls[0]!.path, "/NodeSettings/n1/stop");
  assert.equal(node.calls[0]!.body, '["pinellas"]');
});

test("the local network looks, over HTTPS too, until it is shut out", async (t) => {
  const near = lanOf(networkInterfaces()).hosts.find((host) => isIPv4(host));
  if (!near) return t.skip("This computer is in no private network");
  const publicPort = await freePort();
  const tlsPort = await freePort();
  const { ask, root } = await start(t, { publicPort, tlsPort });
  const here = await ask("GET", "/api/session");
  const { secure, network, localIp } = here.json.addresses;
  assert.equal(network, `http://${new URL(secure!).hostname}:${publicPort}`);
  const name = new URL(secure!).hostname;
  assert.ok(localIp);

  const file = await ask("GET", "/api/miner.crt");
  assert.equal(file.headers["content-type"], "application/x-x509-ca-cert");
  const ca = new X509Certificate(file.bytes).toString();

  const over =
    (scheme: "http" | "https") =>
    (path: string, headers: Record<string, string> = {}, method = "GET") =>
      new Promise<{
        status: number;
        headers: IncomingHttpHeaders;
        text: string;
      }>((resolve, reject) => {
        const ask = scheme === "http" ? request : secureRequest;
        ask(
          {
            host: near,
            port: scheme === "http" ? publicPort : tlsPort,
            servername: name,
            ca,
            path,
            method,
            agent: false,
            headers: { host: name, ...headers },
          },
          async (res) => {
            let text = "";
            for await (const chunk of res) text += chunk;
            resolve({ status: res.statusCode!, headers: res.headers, text });
          },
        )
          .once("error", reject)
          .end();
      });
  for (const scheme of ["http", "https"] as const) {
    const visit = over(scheme);
    const session = JSON.parse((await visit("/api/session")).text) as Session;
    assert.equal(session.who, "Local network");
    assert.equal(session.canChange, false);
    assert.equal("publicIp" in session.addresses, false);
    for (const host of [near, near + ":80"])
      assert.equal((await visit("/", { host })).status, 200, host);
    for (const host of ["evil.example", "other.local"])
      assert.equal((await visit("/", { host })).status, 403, host);
    for (const path of ["/api/miner.crt", "/api/config", "/api/config/export"])
      assert.equal((await visit(path)).status, 403, path);
    const forged = {
      origin: `${scheme}://${name}`,
      "content-type": "application/json",
      "tailscale-user-login": "ann@example.com",
    };
    assert.equal(
      (await visit("/api/counties/command", forged, "POST")).status,
      403,
    );
    const policy = async (path: string) =>
      (await visit(path)).headers["cross-origin-resource-policy"];
    assert.equal(await policy("/theme.js"), "cross-origin");
    assert.equal(await policy("/"), "same-origin");
  }
  // Somebody in the network can point that name at this computer's own port.
  assert.equal((await ask("GET", "/", undefined, { host: name })).status, 403);

  const client = connect(`https://${near}:${tlsPort}`, {
    ca,
    servername: name,
  });
  t.after(() => client.destroy());
  // Over HTTP/2 the name in the address bar is not in Host.
  for (const [status, names] of [
    [200, { ":authority": name }],
    [403, { ":authority": "evil.example" }],
    [403, { ":authority": "evil.example", host: name }],
  ] as const) {
    const stream = client.request({ ":path": "/", ...names });
    const [headers] = await once(stream, "response");
    assert.equal(headers[":status"], status);
  }

  mkdirSync(join(root, "own"), { recursive: true });
  for (const text of ['{"lan":false}', "{broken"]) {
    writeFileSync(join(root, "own/access.json"), text);
    t.mock.method(console, "warn", () => {});
    await assert.rejects(over("http")("/"), /ECONNRESET|hang up/);
    await assert.rejects(over("https")("/"), /ECONNRESET|hang up|disconnected/);
  }
  const { network: gone } = (await ask("GET", "/api/session")).json.addresses;
  assert.equal(gone, undefined);
});

test("bad input is refused before it reaches a file or the node", async (t) => {
  const { ask, node } = await start(t);
  for (const [method, url, body] of [
    ["GET", "/api/config/raw?name=../config"],
    ["GET", "/api/config/raw?name=..%2Fconfig"],
    ["GET", "/api/history?metrics=nope&by=metric&from=1&to=2"],
    ["GET", "/api/history?metrics=done&by=metric&from=2&to=1"],
    ["POST", "/api/counties/command", { action: "wipe", counties: [] }],
    ["POST", "/api/counties/command", { action: "stop", counties: ["a/b"] }],
  ] as const) {
    const { status, json } = await ask(method, url, body);
    assert.equal(status, 400, url);
    assert.equal(typeof json.message, "string");
  }
  const huge = { text: "x".repeat(17_000_000), etag: null, apply: false };
  assert.equal(
    (await ask("PUT", "/api/config/raw?name=huge", huge)).status,
    413,
  );
  assert.equal(node.calls.length, 0);
});

test("a refused file is put back, and the node's words reach the page", async (t) => {
  const { ask, node, text, path, etag } = await start(t);
  node.status = 409;
  node.answer = { message: "Inconsistent site policy for dep" };
  const next = PINELLAS + "retryMs: 5000\n";
  const url = "/api/config/raw?name=pinellas";
  const save = { text: next, etag: await etag("pinellas"), apply: true };
  const refused = await ask("PUT", url, save);
  assert.equal(refused.status, 409);
  assert.deepEqual(refused.json, {
    message: "Inconsistent site policy for dep",
  });
  assert.equal(node.calls[0]!.seen, next);
  assert.equal(text("pinellas"), PINELLAS);

  // A new file that is refused does not stay behind.
  const fresh = { text: "state: FL\n", etag: null, apply: true };
  await ask("PUT", "/api/config/raw?name=lake", fresh);
  assert.equal(existsSync(path("lake")), false);

  node.status = 200;
  assert.equal((await ask("PUT", url, save)).status, 200);
  assert.equal(text("pinellas"), next);
  assert.equal(statSync(path("pinellas")).mode & 0o777, 0o600);
  // Somebody else's edit is not overwritten.
  assert.equal((await ask("PUT", url, save)).status, 409);
  for (const wrong of ["a: [", "enabled: true\n", "- list\n"]) {
    const bad = { text: wrong, etag: await etag("pinellas"), apply: false };
    assert.equal((await ask("PUT", url, bad)).status, 400, wrong);
  }
  const moved = {
    text: CONFIG.replace("n1", "n2"),
    etag: await etag(""),
    apply: false,
  };
  assert.match(
    (await ask("PUT", "/api/config/raw?name=", moved)).json.message,
    /nodeId/,
  );
  assert.deepEqual(readdirSync(join(path(""), "../counties")).toSorted(), [
    "pinellas.yaml",
    "volusia.yaml",
  ]);
});

test("sources on one site change together, in both counties", async (t) => {
  const { ask, node, text, etag } = await start(t);
  const url = "/api/config/knobs?name=pinellas";
  const change = async (key: string, value: number) =>
    ask("PATCH", url, {
      etag: await etag("pinellas"),
      changes: [{ path: ["sources", "permits", "pacing", key], value }],
    });
  assert.equal((await change("minGapMs", 1500)).status, 200);
  assert.equal(node.calls.at(-1)!.path, "/NodeSettings/n1/apply");
  assert.equal(node.calls.at(-1)!.body, '["pinellas","volusia"]');
  assert.equal(text("pinellas"), PINELLAS.replace("900", "1500"));
  assert.equal(text("volusia"), VOLUSIA.replace("900", "1500"));

  // The node here never takes anything over, so both files are ahead of it.
  const both = await change("minGapMs", 1600);
  assert.equal(both.status, 409);
  assert.match(both.json.message, /not applied/);
  // Alone it is saved, and applied only together with the other edits.
  const calls = node.calls.length;
  const saved = await change("concurrency", 5);
  assert.equal(saved.json.file, "not applied");
  assert.equal(
    node.calls.slice(calls).some((c) => c.path.includes("apply")),
    false,
  );
  assert.match(text("pinellas"), /concurrency: 5, minGapMs: 1500/);

  const forbidden = await ask("PATCH", url, {
    etag: await etag("pinellas"),
    changes: [{ path: ["state"], value: "GA" }],
  });
  assert.equal(forbidden.status, 400);
});

test("nothing changes while attached for reading", async (t) => {
  const { ask, node, text, etag } = await start(t, { readOnly: true });
  const save = {
    text: "state: GA\n",
    etag: await etag("pinellas"),
    apply: false,
  };
  const refused = await ask("PUT", "/api/config/raw?name=pinellas", save);
  assert.equal(refused.status, 403);
  assert.match(refused.json.message, /reading only/);
  assert.equal(text("pinellas"), PINELLAS);
  const command = { action: "stop", counties: ["pinellas"] };
  assert.equal(
    (await ask("POST", "/api/counties/command", command)).status,
    403,
  );
  assert.equal(node.calls.length, 0);
});

test("an export comes back in, file by file", async (t) => {
  const { ask, text, path, node } = await start(t);
  const archive = await ask("GET", "/api/config/export");
  assert.match(archive.headers["content-disposition"]!, /\.zip"$/);
  const type = { "content-type": "application/zip" };
  const files = async (bytes: Buffer, query: string) =>
    ask("POST", `/api/config/import?${query}`, bytes, type);
  assert.deepEqual(
    (await files(archive.bytes, "preview=true")).json.files.map(
      (f) => f.name + ":" + f.state,
    ),
    [":same", "pinellas:same", "volusia:same"],
  );

  const mixed = await zip([
    Zip.file("counties/pinellas.yaml", PINELLAS + "retryMs: 9000\n"),
    Zip.file("counties/lake.yaml", "state: FL\n"),
    Zip.file("counties/polk.yaml", "enabled: true\nstate: FL\n"),
    Zip.file("../../escape.yaml", "state: FL\n"),
  ]);
  const preview = await files(mixed, "preview=true");
  assert.deepEqual(
    preview.json.files.map((f) => f.name + ":" + f.state),
    [
      "pinellas:changed",
      "lake:new",
      "polk:invalid",
      "../../escape.yaml:invalid",
    ],
  );
  assert.equal(text("pinellas"), PINELLAS);
  // Nobody writes what they have not looked at, or have looked at too early.
  const seen = `&etag=${preview.json.etag}`;
  assert.equal((await files(mixed, "names=lake")).status, 409);
  writeFileSync(path("pinellas"), PINELLAS + "retryMs: 1\n");
  assert.equal((await files(mixed, "names=lake" + seen)).status, 409);
  writeFileSync(path("pinellas"), PINELLAS);
  assert.equal((await files(mixed, "names=lake,polk" + seen)).status, 400);
  assert.equal(existsSync(path("lake")), false);
  assert.equal((await files(mixed, "names=lake" + seen)).status, 200);
  assert.equal(text("lake"), "state: FL\n");
  assert.equal(text("pinellas"), PINELLAS);
  assert.equal(
    (await files(Buffer.from("no zip"), "preview=true")).status,
    400,
  );
  // The second file cannot take its place: the first gets its old text back.
  const two = await zip([
    Zip.file("counties/lake.yaml", "state: GA\n"),
    Zip.file("counties/pinellas.yaml", PINELLAS + "retryMs: 9000\n"),
  ]);
  const both = (await files(two, "preview=true")).json.etag;
  const { rename } = fsPromises;
  const failing = async (...at: number[]) => {
    let renames = 0;
    const full = t.mock.method(
      fsPromises,
      "rename",
      async (from: string, to: string) => {
        if (at.includes(++renames)) throw Error("ENOSPC");
        return rename(from, to);
      },
    );
    syncBuiltinESMExports();
    const answer = await files(two, `names=lake,pinellas&etag=${both}`);
    full.mock.restore();
    syncBuiltinESMExports();
    return answer;
  };
  const failed = await failing(2);
  assert.equal(failed.status, 500);
  assert.equal(text("lake"), "state: FL\n");
  assert.equal(text("pinellas"), PINELLAS);
  assert.deepEqual(readdirSync(dirname(path("lake"))).toSorted(), [
    "lake.yaml",
    "pinellas.yaml",
    "volusia.yaml",
  ]);
  // Not even that works: the old text stays beside the new one.
  const { message } = (await failing(2, 3)).json as unknown as Refusal;
  const [kept] = /\S+\.old/.exec(message)!;
  assert.equal(readFileSync(kept, "utf8"), "state: FL\n");
  rmSync(kept);
  writeFileSync(path("lake"), "state: FL\n");
  const shared = Buffer.from(CONFIG + "publishConcurrency: 2\n");
  const yaml = { "content-type": "application/yaml" };
  const url = "/api/config/import?name=config&";
  const { etag } = (await ask("POST", url + "preview=true", shared, yaml)).json;
  const one = await ask("POST", `${url}names=&etag=${etag}`, shared, yaml);
  assert.deepEqual(one.json.files, [
    { name: "", state: "changed", message: null },
  ]);
  assert.equal(text(""), shared.toString());
  // It never tells the node anything.
  assert.equal(node.calls.length, 0);
});

test("a command the node is slow to answer is pending, not failed", async () => {
  const slow = Layer.succeed(
    Restate,
    Restate.of({
      nodeUp: Effect.succeed(true),
      call: () => Effect.never,
      query: () => Effect.succeed([]),
    }),
  );
  const fleet = Layer.mock(Fleet, {
    settings: Effect.succeed({ shared: { nodeId: "n1" }, counties: [] }),
  });
  const { refused, next } = await Effect.gen(function* () {
    const control = yield* Control;
    // As in a request that must not be cut short.
    const sent = yield* Effect.uninterruptible(
      Effect.flip(control.alone(control.command("stop", ["a"]))),
    ).pipe(Effect.forkChild);
    yield* TestClock.adjust("61 seconds");
    // The node may still read the files, so nobody may write them.
    let next = "waits";
    yield* control
      .alone(Effect.sync(() => (next = "ran")))
      .pipe(Effect.forkChild);
    yield* TestClock.adjust("1 second");
    return { refused: yield* Fiber.join(sent), next };
  }).pipe(
    Effect.provide(
      Control.layer.pipe(
        Layer.provide([slow, fleet]),
        Layer.merge(TestClock.layer()),
      ),
    ),
    Effect.runPromise,
  );
  assert.equal(next, "waits");
  assert.equal((refused as Refused).pending, true);
  assert.equal(refused.status, 504);
});

test("only people who may make changes get the texts of errors", async () => {
  const [others, trusted] = await Effect.gen(function* () {
    const live = yield* Live;
    const problem = { severity: "slow", title: "2 fail", detail: "parcel 7" };
    yield* live.set("problems", {
      items: [problem],
      reasons: ["INVALID_SITUS", "parcel 7", "No such parcel 7"].map(
        (code) => ({ county: "lake", code, count: 2 }),
      ),
      error: "parcel 7",
    } as never);
    return yield* Effect.all(
      [false, true].map((t) => Stream.runHead(live.events(t))),
    );
  }).pipe(Effect.provide(Live.layer), Effect.runPromise);
  assert.match(JSON.stringify(others), /2 fail/);
  assert.match(
    JSON.stringify(others),
    /INVALID_SITUS\\",\\"count\\":2\}.*OTHER\\",\\"count\\":4\}/,
  );
  assert.doesNotMatch(JSON.stringify(others), /parcel 7/);
  assert.match(JSON.stringify(trusted), /parcel 7.*parcel 7/);
});

test("nothing changes while a command without an answer may still run", async () => {
  let open: object[] | null = null;
  const restate = Layer.succeed(
    Restate,
    Restate.of({
      nodeUp: Effect.succeed(true),
      call: () =>
        Effect.fail(new RestateError({ message: "gone", status: null })),
      query: () =>
        open
          ? Effect.succeed(open as never[])
          : Effect.fail(new RestateError({ message: "gone", status: null })),
    }),
  );
  const fleet = Layer.mock(Fleet, {
    settings: Effect.succeed({ shared: { nodeId: "n1" }, counties: [] }),
  });
  await Effect.gen(function* () {
    const control = yield* Control;
    const write = Effect.match(control.alone(Effect.succeed("written")), {
      onSuccess: (done) => done as string | number,
      onFailure: ({ status }) => status,
    });
    assert.equal(yield* write, "written"); // Files alone do not need Restate.
    yield* Effect.flip(control.alone(control.command("apply", ["a"])));
    assert.equal(yield* write, 503);
    open = [{ id: "inv_1" }];
    assert.equal(yield* write, 409);
    open = [];
    assert.equal(yield* write, "written");
    open = null;
    assert.equal(yield* write, "written");
  }).pipe(
    Effect.provide(Control.layer.pipe(Layer.provide([restate, fleet]))),
    Effect.runPromise,
  );
});
