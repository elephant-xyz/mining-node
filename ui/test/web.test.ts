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
import {
  createServer,
  request,
  type IncomingHttpHeaders,
  type IncomingMessage,
} from "node:http";
import { connect } from "node:http2";
import { request as secureRequest } from "node:https";
import { isIPv4, type AddressInfo } from "node:net";
import { syncBuiltinESMExports } from "node:module";
import fsPromises from "node:fs/promises";
import { networkInterfaces, tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { createInterface } from "node:readline";
import { Readable } from "node:stream";
import { text as textOf } from "node:stream/consumers";
import { ChildProcessSpawner } from "effect/process";
import { test, type TestContext } from "node:test";
import {
  Deferred,
  type Duration,
  Effect,
  Fiber,
  Layer,
  ManagedRuntime,
  Stream,
} from "effect";
import { Zip } from "effect/encoding";
import { TestClock } from "effect/testing";
import type { Knobs, RawFile, Session, Share } from "../shared/contract.ts";
import type { ImportFile, Refusal } from "../shared/requests.ts";
import { lanOf } from "../server/access.ts";
import { Refused } from "../server/api.ts";
import { Control } from "../server/control.ts";
import { Env } from "../server/env.ts";
import { Fleet } from "../server/fleet.ts";
import { History } from "../server/history.ts";
import { Live } from "../server/live.ts";
import { Restate, RestateError } from "../server/restate.ts";
import { GUEST, makeDoor } from "../server/share.ts";
import { Tunnel, VERSION } from "../server/tunnel.ts";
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
const TAILNET = "studio.tail1.ts.net";
/** What Tailscale Serve sends on for somebody. */
const BOB = {
  host: TAILNET,
  origin: `https://${TAILNET}`,
  "x-forwarded-for": "100.64.0.9",
  "tailscale-user-login": "bob@example.com",
};
async function start(
  t: TestContext,
  { readOnly = false, publicPort = 0, tlsPort = 0, ownClock = false } = {},
) {
  const root = mkdtempSync(join(tmpdir(), "dashboard-"));
  t.after(() => rmSync(root, { recursive: true }));
  mkdirSync(join(root, "counties"));
  mkdirSync(join(root, "page/assets"), { recursive: true });
  writeFileSync(join(root, "page/index.html"), "<body>Miner</body>");
  writeFileSync(join(root, "page/tv.html"), "<body>Television</body>");
  writeFileSync(join(root, "page/theme.js"), "");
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
  /** The way in from outside, which ends at our own socket. */
  const tunnel = {
    socket: "",
    open: 0,
    /** Somebody could still come in while it ended. */
    late: false,
    broken: Deferred.makeUnsafe<never, Refused>(),
  };
  /** What Tailscale says here, whatever runs on the computer of the test. */
  const tailscale = { state: "Running" };
  const spawner = Layer.effect(
    ChildProcessSpawner.ChildProcessSpawner,
    Effect.map(ChildProcessSpawner.ChildProcessSpawner, (real) => ({
      ...real,
      string: (command, options) =>
        "command" in command && /tailscale$/i.test(command.command)
          ? Effect.sync(() =>
              JSON.stringify({
                BackendState: tailscale.state,
                Self: { DNSName: TAILNET + ".", TailscaleIPs: ["100.64.0.1"] },
              }),
            )
          : real.string(command, options),
    })),
  );
  const runtime = ManagedRuntime.make(
    web(join(root, "page")).pipe(
      Layer.provide(Layer.mergeAll(History.layer, Fleet.layer)),
      Layer.provideMerge(Live.layer),
      Layer.provide(Restate.layer),
      Layer.provide(
        Layer.succeed(Tunnel, {
          open: (socket) =>
            Effect.acquireRelease(
              Effect.sync(() => {
                tunnel.socket = socket;
                tunnel.open++;
                return {
                  host: "test.example",
                  ended: Deferred.await(tunnel.broken),
                };
              }),
              () =>
                Effect.promise(async () => {
                  tunnel.late ||= existsSync(tunnel.socket);
                  await sleep(100);
                  tunnel.open--;
                }),
            ),
        }),
      ),
      Layer.provide(Layer.succeed(Env, env)),
      Layer.provide(spawner),
      Layer.provide(NodeServices.layer),
      Layer.provideMerge(ownClock ? TestClock.layer() : Layer.empty),
    ),
  );
  await runtime.runPromise(Effect.void);
  t.after(() => runtime.dispose());

  const ask = (
    method: string,
    url: string,
    body?: unknown,
    headers: Record<string, string> = {},
    socketPath?: string,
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
          socketPath,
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
  /** Only with a clock of its own. */
  const pass = (time: Duration.Input) =>
    runtime.runPromise(TestClock.adjust(time));
  return {
    ask,
    node,
    text,
    path,
    etag,
    root,
    live,
    pass,
    tunnel,
    tailscale,
    port: env.port,
  };
}

const zip = (entries: Zip.ContentEntry[]) =>
  Effect.runPromise(
    Stream.fromIterable(entries).pipe(
      Stream.pipeThroughChannel(Zip.encode()),
      Stream.runCollect,
      Effect.map((chunks) => Buffer.concat([...chunks])),
    ),
  );

/** The messages of an open event stream, one by one. */
function messages(body: NodeJS.ReadableStream | ReadableStream) {
  const lines = createInterface({ input: Readable.from(body) });
  const all = lines[Symbol.asyncIterator]();
  return async () => {
    const message: Record<string, string> = {};
    for (;;) {
      const { value, done } = await all.next();
      if (done) return null;
      if (!value) return message;
      const [, key, text] = /^(\w*): ?(.*)$/.exec(value)!;
      message[key!] = text!;
    }
  };
}

test("the page gets everything once and then the changes, packed or not", async (t) => {
  const { live, port } = await start(t);
  const set = (id: string) =>
    Effect.runPromise(
      live.set("node", { id } as Parameters<typeof live.set<"node">>[1]),
    );
  const open = async (query: string, headers: Record<string, string>) => {
    const leave = new AbortController();
    const response = await fetch(`http://127.0.0.1:${port}/api/live${query}`, {
      headers,
      signal: AbortSignal.any([leave.signal, AbortSignal.timeout(5_000)]),
    });
    return {
      packed: response.headers.get("content-encoding"),
      next: messages(response.body!),
      leave: () => leave.abort(),
    };
  };
  for (const packing of ["identity", "gzip, deflate, br, zstd"]) {
    await set("first");
    const headers = { "accept-encoding": packing };
    const page = await open("?since=", headers);
    assert.equal(page.packed, packing === "identity" ? null : "gzip");
    const first = (await page.next())!;
    assert.deepEqual(JSON.parse(first.data!)[0].node, { id: "first" });
    await set("second");
    assert.equal((await page.next())!.data, '{"node":{"id":"second"}}');
    page.leave();
    // Back again, it hears only what it missed. Nothing new is said too.
    const back = await open("?since=x", {
      ...headers,
      "last-event-id": first.id!,
    });
    const missed = (await back.next())!;
    assert.equal(missed.data, '{"node":{"id":"second"}}');
    back.leave();
    const again = await open(`?since=${missed.id}`, headers);
    assert.equal((await again.next())!.data, "{}");
    again.leave();
    // Work that costs something stops soon after the visitor has gone.
    for (let i = 0; i < 40 && Effect.runSync(live.watched); i++)
      await sleep(50);
    assert.equal(Effect.runSync(live.watched), false, packing);
  }
});

test("serves the page to this computer and nothing to a foreign site", async (t) => {
  const { ask } = await start(t);
  const html = { accept: "text/html" };
  const page = await ask("GET", "/counties/pinellas", undefined, html);
  assert.match(page.bytes.toString(), /^<body>Miner<script .*<\/body>$/);
  assert.equal(page.headers["cache-control"], "no-store");
  for (const path of ["/tv", "/tv.html", "/tv?x"])
    assert.match(
      (await ask("GET", path, undefined, html)).bytes.toString(),
      /^<body>Television<script .* id="live".*<\/body>$/,
    );
  const theme = await ask("GET", "/theme.js");
  assert.equal(theme.headers["cache-control"], "private, max-age=86400");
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

test("everybody on the tailnet may change things", async (t) => {
  const { ask, node } = await start(t);
  const { json: session } = await ask("GET", "/api/session", undefined, BOB);
  assert.deepEqual(
    [session.who, session.canChange, session.reason],
    ["bob@example.com", true, null],
  );
  assert.equal(session.addresses.tailnetIp, "100.64.0.1");
  const file = "/api/config/raw?name=pinellas";
  assert.equal((await ask("GET", file, undefined, BOB)).status, 200);

  const command = { action: "stop", counties: ["pinellas"] };
  const stop = (headers: Record<string, string>) =>
    ask("POST", "/api/counties/command", command, headers);
  // A foreign page in Bob's browser, and a proxy that is not Tailscale's.
  for (const other of [
    { origin: "https://evil.example" },
    { host: "localhost", origin: "http://localhost" },
  ])
    assert.equal((await stop({ ...BOB, ...other })).status, 403);
  assert.equal(node.calls.length, 0);
  node.answer = { counties: { pinellas: { state: "stopped" } } };
  assert.deepEqual((await stop(BOB)).json, {
    counties: { pinellas: "stopped" },
  });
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
  // A browser on this computer goes on to the page that can change things.
  const html = { accept: "text/html,*/*;q=0.8" };
  const home = `http://${name.replace(/local$/, "localhost")}:${publicPort}`;
  const moved = [
    await over("http")("/county/lake?a=1", html),
    await over("https")("/county/lake?a=1", html),
    await ask("GET", "/county/lake?a=1", undefined, { host: name, ...html }),
  ];
  assert.deepEqual(
    moved.map(({ status, headers }) => [status, headers.location]),
    Array(3).fill([302, home + "/county/lake?a=1"]),
  );
  // Nothing else does, and a refused page is a text to read.
  assert.equal((await over("http")("/api/session", html)).status, 200);
  assert.equal((await over("http")("/", { ...html, host: near })).status, 200);
  const refused = await over("http")("/", { ...html, host: "evil.example" });
  assert.equal(refused.status, 403);
  assert.match(refused.text, /^This address does not belong/);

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
  // The first two have a list of logins, which is not read any more.
  writeFileSync(join(root, "own/access.json"), '{"allow":["a@example.com"]}');
  assert.equal((await over("http")("/")).status, 200);
  for (const text of ['{"allow":[],"lan":false}', '{"lan":false}', "{broken"]) {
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
  const applied = node.calls.filter((c) => c.path.endsWith("/apply"));
  assert.deepEqual(
    applied.map((c) => c.body),
    ['["pinellas","volusia"]'],
  );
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

test("a stopped county changes no running one", async (t) => {
  const { ask, text, etag, root } = await start(t);
  const file = join(root, "config.applied.json");
  const applied = JSON.parse(readFileSync(file, "utf8"));
  applied.counties.pinellas.enabled = false;
  writeFileSync(file, JSON.stringify(applied));
  const done = await ask("PATCH", "/api/config/knobs?name=pinellas", {
    etag: await etag("pinellas"),
    changes: [
      { path: ["sources", "permits", "pacing", "minGapMs"], value: 1500 },
    ],
  });
  assert.equal(done.status, 200);
  assert.equal(text("pinellas"), PINELLAS.replace("900", "1500"));
  assert.equal(text("volusia"), VOLUSIA);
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

test("a page goes on where it was, until its visitor may not look", async (t) => {
  const { live, port, pass, tailscale } = await start(t, { ownClock: true });
  await Effect.runPromise(
    live.set("problems", { error: "</script>parcel 7", items: [] } as never),
  );
  const ask = (path: string) =>
    new Promise<IncomingMessage>((resolve, reject) =>
      request(
        {
          host: "127.0.0.1",
          port,
          path,
          agent: false,
          headers: { ...BOB, accept: "text/html" },
        },
        resolve,
      )
        .once("error", reject)
        .end(),
    );
  const [, since, state] =
    /<script type="application\/json" id="live" data-via="tailscale" data-since="(\S+)">(.*?)<\/script>/.exec(
      (await textOf(await ask("/"))).toString(),
    )!;
  assert.equal(JSON.parse(state!).problems.error, "</script>parcel 7");
  const next = messages(await ask(`/api/live?since=${since}`));
  assert.deepEqual(await next(), { id: since, data: "{}" });

  tailscale.state = "Stopped";
  let open = true;
  const end = (async () => {
    while (await next());
    open = false;
  })();
  for (let seconds = 0; seconds < 120 && open; seconds += 5) {
    await pass("5 seconds");
    await sleep(20); // The questions to the system take real time.
  }
  assert.equal(open, false);
  await end;
});

test("everybody gets the texts of errors, and only who may share it the link", async () => {
  const [others, trusted, moved] = await Effect.gen(function* () {
    const live = yield* Live;
    yield* live.set("problems", {
      items: [{ severity: "slow", title: "2 fail", detail: "parcel 7" }],
      reasons: [{ county: "lake", code: "No such parcel 7", count: 2 }],
      error: "parcel 7 at https://x.example/?token=abc in /Users/ann/x",
    } as never);
    yield* live.set("share", { state: "on", url: "https://a.b/#key" } as never);
    const first = (trusted: boolean, since?: string) =>
      Effect.map(Stream.runHead(live.events(trusted, since)), (event) =>
        JSON.stringify(event),
      );
    return [
      yield* first(false),
      yield* first(true),
      // What was sent to somebody with more rights is no start for a change.
      yield* first(false, live.snapshot(true).id),
    ];
  }).pipe(Effect.provide(Live.layer), Effect.runPromise);
  for (const seen of [others!, trusted!]) {
    assert.equal(seen.match(/parcel 7/g)?.length, 3);
    assert.doesNotMatch(seen, /token=abc|ann/);
  }
  assert.match(trusted!, /#key/);
  assert.doesNotMatch(others!, /#key/);
  assert.equal(moved, others);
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

/** What a visitor can write to look like the operator. */
const FORGED = {
  host: "localhost",
  origin: "http://localhost",
  "content-type": "application/json",
  "tailscale-user-login": "owner@example.com",
  "x-forwarded-for": "127.0.0.1",
};

/** A dashboard that can be shared, and somebody at the other end of the link. */
async function outside(t: TestContext, options = {}) {
  const dashboard = await start(t, options);
  const { ask, tunnel, live } = dashboard;
  const guest = async (
    method: string,
    path: string,
    headers = {},
    body?: string,
  ) => {
    const { status, bytes, ...rest } = await ask(
      method,
      path,
      body === undefined ? undefined : Buffer.from(body),
      { host: "test.example", ...headers },
      tunnel.socket,
    );
    return { status, headers: rest.headers, body: bytes.toString() };
  };
  const { fetch } = globalThis;
  t.mock.method(globalThis, "fetch", async (...args: [string]) =>
    args[0] === "https://test.example/" ? guest("GET", "/") : fetch(...args),
  );
  const state = () => live.get("share")!;
  const until = async (wanted: string) => {
    for (let i = 0; i < 100 && state().state !== wanted; i++) await sleep(20);
    assert.equal(state().state, wanted);
    return state();
  };
  const share = (hours: number, headers = {}) =>
    ask("POST", "/api/share", { hours }, headers);
  /** Shares, and enters with the link. */
  const enter = async () => {
    assert.equal((await share(8)).status, 200);
    const on = (await until("on")) as Share & { state: "on" };
    const [address, key] = on.url.split("#") as [string, string];
    assert.equal(address, "https://test.example/");
    const { status, headers } = await guest("POST", "/enter", {}, key);
    assert.equal(status, 204);
    const set = headers["set-cookie"]![0]!;
    return { key, set, cookie: { cookie: set.split(";")[0]! } };
  };
  return { ...dashboard, guest, state, until, share, enter };
}

test("only somebody who may change things can share the dashboard", async (t) => {
  const { root, share, state, tunnel } = await outside(t);
  const off = { state: "off", problem: null };
  assert.deepEqual(state(), off);
  // Not from Tailscale Serve, which keeps the name in the address bar.
  const ann = { "tailscale-user-login": "ann@example.com" };
  assert.equal((await share(1, ann)).status, 403);
  assert.equal((await share(2)).status, 400);
  assert.deepEqual(state(), off);
  assert.equal(tunnel.open, 0);
  assert.deepEqual(
    readdirSync(join(root, "own")).filter((f) => /^share-|flared/.test(f)),
    [],
  );
  const attached = await outside(t, { readOnly: true });
  assert.equal((await attached.share(1)).status, 403);
  assert.equal(attached.state(), null);
});

test("the address alone shows nothing, whatever the visitor claims to be", async (t) => {
  const { guest, enter, tunnel, live } = await outside(t);
  const { key, set } = await enter();
  assert.match(
    set,
    /^__Host-guest=.*; Path=\/; Max-Age=28\d{3}; Secure; HttpOnly; SameSite=Strict$/,
  );
  assert.equal(statSync(tunnel.socket).mode & 0o777, 0o600);
  await Effect.runPromise(live.set("node", { id: "secret-node" } as never));
  for (const headers of [
    {},
    FORGED,
    { cookie: "__Host-guest=" + key.slice(1) },
    { cookie: "x=" + key },
  ])
    for (const path of [
      "/",
      "/settings",
      "/index.html",
      "/theme.js",
      "/api/live?since=",
      "/api/session",
      "/api/config",
      "/api/history",
      "/assets/app-1.js",
    ]) {
      const { status, body, headers: sent } = await guest("GET", path, headers);
      assert.equal(status, 401, path);
      assert.doesNotMatch(body, /Miner<|secret|let a/);
      assert.equal(sent["referrer-policy"], "no-referrer");
      assert.equal(sent["x-robots-tag"], "noindex, nofollow");
      assert.equal(sent["cache-control"], "no-store");
      assert.equal(sent["set-cookie"], undefined);
    }
  assert.equal((await guest("POST", "/enter", FORGED, "wrong")).status, 403);
  assert.equal((await guest("POST", "/enter", {}, key.repeat(50))).status, 403);
});

test("a guest looks and can do nothing else", async (t) => {
  const { ask, guest, enter, node } = await outside(t);
  const { cookie } = await enter();
  const headers = { ...FORGED, ...cookie };
  assert.match(
    (await guest("GET", "/", { ...headers, accept: "text/html" })).body,
    /Miner<script .* data-via="link"/,
  );
  assert.match(
    (await guest("GET", "/tv", { ...headers, accept: "text/html" })).body,
    /Television<script .* data-via="link"/,
  );
  const asset = await guest("GET", "/assets/app-1.js", headers);
  assert.match(asset.body, /let a = 1;/);
  // Or Cloudflare would answer strangers from its cache.
  assert.match(asset.headers["cache-control"]!, /^private/);
  const { who, via, reason } = GUEST;
  assert.deepEqual(
    JSON.parse((await guest("GET", "/api/session", headers)).body),
    { who, via, addresses: { here: "" }, canChange: false, reason },
  );
  assert.equal((await guest("GET", "/api/nodes", headers)).body, "[]");
  const now = Date.now();
  const history = `/api/history?metrics=cpu&by=metric&from=${now - 3_600_000}&to=${now}`;
  assert.equal((await guest("GET", history, headers)).status, 200);
  // Allowed, but this county has no records to read. The log is not for guests.
  const log = t.mock.method(console, "log", () => {});
  for (const path of [
    "/api/samples?county=a&group=g&transform=b&kind=errored&code=c",
    "/api/failures?county=a&text=parcel",
  ])
    assert.equal((await guest("GET", path, headers)).status, 503, path);
  assert.equal(log.mock.callCount(), 0);
  assert.equal(
    (await ask("GET", "/api/failures?county=a&text=abc")).status,
    503,
  );
  assert.notEqual(log.mock.callCount(), 0);
  log.mock.restore();
  for (const path of [
    "/api/config",
    "/api/config/raw?name=",
    "/api/config/knobs?name=",
    "/api/config/export",
    "/api/miner.crt",
  ])
    assert.equal((await guest("GET", path, headers)).status, 403, path);
  for (const [method, path] of [
    ["POST", "/api/counties/command"],
    ["POST", "/api/share"],
    ["PUT", "/api/config/raw?name="],
    ["PATCH", "/api/config/knobs?name="],
    ["DELETE", "/"],
    ["OPTIONS", "/"],
  ] as const)
    assert.equal((await guest(method, path, headers, "{}")).status, 405, path);
  assert.equal(node.calls.length, 0);
});

test("guests are counted, see errors but no link, and are cut off at once", async (t) => {
  const { guest, enter, tunnel, live, state, share, until } = await outside(t);
  const { cookie, key } = await enter();
  await Effect.runPromise(
    live.set("problems", {
      items: [
        {
          severity: "stop",
          title: "Cannot read /Users/ann/x on 10.1.2.3",
          detail: "parcel 7",
        },
      ],
      reasons: [
        { code: "PARCEL_MISSING" },
        { code: "Ann Smith has no parcel" },
      ],
    } as never),
  );
  let seen = "";
  const look = async (path: string, headers = {}) => {
    const stream = await new Promise<IncomingMessage>((resolve, reject) =>
      request(
        {
          socketPath: tunnel.socket,
          path,
          headers: { ...cookie, ...headers },
        },
        resolve,
      )
        .once("error", reject)
        .end(),
    );
    stream.on("error", () => {});
    stream.on("data", (chunk) => (seen += chunk));
    return new Promise((resolve) => stream.once("close", resolve));
  };
  const over = [look("/api/live?since=")];
  await sleep(200);
  assert.equal((state() as { guests: number }).guests, 1);
  seen += (await guest("GET", "/", { ...cookie, accept: "text/html" })).body;
  assert.equal(seen.match(/"share":null/g)?.length, 2);
  for (const error of [/PARCEL_MISSING/g, /Ann Smith has/g, /parcel 7/g])
    assert.equal(seen.match(error)?.length, 2);
  assert.doesNotMatch(seen, /\/ann|10\.1\.2\.3/);
  assert(!seen.includes(key));

  // No other way to ask for it goes uncounted or stays open.
  over.push(look("//api/%6cive;x"));
  over.push(look("/api/live/", { connection: "upgrade", upgrade: "x" }));
  await sleep(100);
  assert.equal((state() as { guests: number }).guests, 3);

  const asked = Date.now();
  assert.equal((await share(0)).status, 200);
  await Promise.all(over);
  assert(Date.now() - asked < 1500, "a stream goes on");
  assert.equal(tunnel.late, false);
  assert.deepEqual(await until("off"), { state: "off", problem: null });
  assert.equal(tunnel.open, 0);
  await assert.rejects(guest("GET", "/", cookie), /ENOENT/);
});

test("sharing ends also when the page that asked for it goes away", async (t) => {
  const { enter, port, until, tunnel } = await outside(t);
  await enter();
  const leave = AbortSignal.timeout(50); // It takes 100.
  const headers = {
    origin: `http://127.0.0.1:${port}`,
    "content-type": "application/json",
  };
  await assert.rejects(
    fetch(`http://127.0.0.1:${port}/api/share`, {
      method: "POST",
      headers,
      body: '{"hours":0}',
      signal: leave,
    }),
  );
  assert.deepEqual(await until("off"), { state: "off", problem: null });
  assert.equal(tunnel.open, 0);
});

test("a new link, many wrong keys or a broken tunnel end the sharing", async (t) => {
  const { guest, enter, until, tunnel } = await outside(t);
  const old = await enter();
  const { socket } = tunnel;
  await enter();
  assert.notEqual(tunnel.socket, socket);
  assert.equal(tunnel.open, 1);
  assert.equal((await guest("GET", "/", old.cookie)).status, 401);

  for (let i = 0; i < 98; i++) await guest("POST", "/enter", {}, "no" + i);
  await guest("GET", "/", { cookie: "__Host-guest=no" }).catch(() => {});
  const { problem } = (await until("off")) as { problem: string };
  assert.match(problem, /many wrong keys/);

  await enter();
  Deferred.doneUnsafe(
    tunnel.broken,
    Effect.fail(new Refused({ status: 502, message: "It ended." })),
  );
  assert.deepEqual(await until("off"), { state: "off", problem: "It ended." });
  assert.equal(tunnel.open, 0);
});

test("a link ends on time, and guests cannot ask without end", async (t) => {
  // The timer runs on the clock of the test, Date on the real one.
  const { enter, until, pass, tunnel } = await outside(t, { ownClock: true });
  await enter();
  await pass("7 hours");
  assert.equal(tunnel.open, 1);
  await pass("1 hour");
  assert.deepEqual(await until("off"), { state: "off", problem: null });
  assert.equal(tunnel.open, 0);
  const door = (until: number) =>
    makeDoor({ until, count: () => Effect.void, shut: () => Effect.void });
  const status = ({ pass, key }: ReturnType<typeof door>) =>
    Effect.runPromise(
      Effect.scoped(
        pass({
          url: "/api/session",
          method: "GET",
          cookies: { "__Host-guest": key },
        } as never),
      ).pipe(
        Effect.match({ onSuccess: () => 200, onFailure: (e) => e.status }),
      ),
    );
  assert.equal(await status(door(Date.now() - 1)), 410);
  // One who looks already asks with the effect made at the start.
  t.mock.timers.enable({ apis: ["Date"], now: Date.now() });
  const early = door(Date.now() + 1000);
  const again = Effect.runPromise(Effect.isSuccess(early.admit()));
  const [asked, before] = [early.admit(), early.open()];
  t.mock.timers.tick(1000);
  assert.deepEqual([await again, before, early.open()], [true, true, false]);
  assert.equal(await Effect.runPromise(Effect.isSuccess(asked)), false);
  const busy = door(Date.now() + 1e6);
  const answers = new Set<number>();
  for (let i = 0; i < 1300; i++) answers.add(await status(busy));
  assert.deepEqual([...answers], [200, 429]);
});

test("the page hears it when Cloudflare gives no new link", async (t) => {
  const own = mkdtempSync(join(tmpdir(), "tunnel-"));
  t.after(() => rmSync(own, { recursive: true }));
  // Stands in for cloudflared, so nothing is downloaded.
  writeFileSync(
    join(own, `cloudflared-${VERSION}`),
    "#!/bin/sh\necho 'failed to request quick Tunnel: status 429' >&2\nexit 1\n",
    { mode: 0o700 },
  );
  const { message } = await Effect.flatMap(Tunnel, (tunnel) =>
    Effect.flip(tunnel.open(join(own, "share-1"))),
  ).pipe(
    Effect.scoped,
    Effect.provide(
      Tunnel.layer.pipe(
        Layer.provide(Layer.succeed(Env, { own } as Env["Service"])),
        Layer.provide(NodeServices.layer),
      ),
    ),
    Effect.runPromise,
  );
  assert.match(message, /no new link for now/);
});
