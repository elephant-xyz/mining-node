import assert from "node:assert/strict";
import { Effect, Exit, Fiber, Layer } from "effect";
import { ChildProcessSpawner } from "effect/process";
import { TestClock } from "effect/testing";
import { test } from "node:test";
import {
  Access,
  identify,
  lanOf,
  mayConnect,
  parsePeer,
  parseSelf,
  refuse,
} from "../server/access.ts";
import { Env } from "../server/env.ts";

const status = (over: object, more: object = {}) =>
  JSON.stringify({
    TUN: true,
    BackendState: "Running",
    Self: {
      DNSName: "studio.tail1.ts.net.",
      TailscaleIPs: ["100.100.1.2", "fd7a:115c:a1e0::1:2"],
      Addrs: ["192.168.1.117:41641", "8.8.4.4:1090", "[2001:db8::1]:41641"],
      ...over,
    },
    ...more,
  });

const self = parseSelf(status({}))!;

test("only this computer and tailnet addresses get a connection", () => {
  for (const address of [
    "127.0.0.1",
    "::1",
    "::ffff:127.0.0.1",
    "100.64.0.1",
    "::ffff:100.100.1.2",
    "fd7a:115c:a1e0::1",
  ])
    assert.equal(mayConnect(address), true, address);
  for (const address of [
    "192.168.1.5",
    "::ffff:192.168.1.5",
    "100.128.0.1",
    "8.8.8.8",
    "fe80::1%en0",
    "fd7a:115c:a1e1::1",
    undefined,
  ])
    assert.equal(mayConnect(address), false, address);
});

test("what Tailscale says about this machine and its peers", () => {
  assert.deepEqual(self, {
    hosts: [
      "studio.tail1.ts.net",
      "studio",
      "100.100.1.2",
      "[fd7a:115c:a1e0::1:2]",
    ],
    name: "studio",
    ip: "100.100.1.2",
    tun: true,
    publicIp: "8.8.4.4",
  });
  // Websites see the exit node instead.
  const away = status({}, { ExitNodeStatus: { ID: "n1", Online: true } });
  assert.equal(parseSelf(away)?.publicIp, null);
  assert.equal(parseSelf(status({ Addrs: null }))?.publicIp, null);
  // Off.
  assert.equal(parseSelf('{"BackendState": "Stopped"}'), null);
  const failed = "failed to connect to local tailscaled";
  assert.equal(parseSelf(`${failed}; it doesn't appear to be running`), null);
  // It runs but did not answer, which says nothing about its peers.
  for (const text of ["", "x", `${failed} (which appears to be running)`])
    assert.throws(() => parseSelf(text));
  assert.equal(
    parsePeer(
      '{"Node":{"Name":"ci.tail1.ts.net.","Tags":["tag:ci"]},"UserProfile":{"LoginName":"tagged-devices"}}',
    ),
    "ci.tail1.ts.net",
  );
  assert.equal(
    parsePeer(
      '{"Node":{"Name":"phone.tail1.ts.net."},"UserProfile":{"LoginName":"bob@example.com"}}',
    ),
    "bob@example.com",
  );
  assert.equal(parsePeer("peer not found\n"), null);
});

test("a foreign site cannot reach the dashboard through a browser", () => {
  const get = (host: string) =>
    refuse({ method: "GET", headers: { host } }, self.hosts);
  for (const host of [
    "localhost:18888",
    "miner.localhost",
    "127.0.0.1:18888",
    "[::1]:80",
    "Studio.tail1.ts.net",
    "studio",
    "100.100.1.2",
    "[fd7a:115c:a1e0::1:2]:80",
  ])
    assert.equal(get(host), null, host);
  for (const host of [
    "evil.com",
    "localhost.evil.com",
    "evil@localhost",
    "192.168.1.5",
    "other.tail1.ts.net",
    "",
  ])
    assert.match(get(host)!, /does not belong/, host);

  const post = (headers: Record<string, string>) =>
    refuse(
      {
        method: "POST",
        headers: {
          host: "miner.localhost",
          origin: "http://miner.localhost",
          "content-type": "application/json; charset=utf-8",
          ...headers,
        },
      },
      self.hosts,
    );
  assert.equal(post({}), null);
  assert.match(post({ origin: "http://evil.com" })!, /own page/);
  assert.match(post({ origin: "http://miner.localhost:81" })!, /own page/);
  assert.match(post({ origin: "null" })!, /own page/);
  assert.match(post({ origin: "" })!, /own page/);
  assert.match(post({ "content-type": "text/plain" })!, /Send JSON/);
  assert.match(post({ "content-type": "" })!, /Send JSON/);
});

test("this computer and everybody on the tailnet may change things", () => {
  const who = (
    address: string,
    headers: Record<string, string> = {},
    peer: string | null = null,
  ) => identify({ address, headers: { host: "localhost", ...headers } }, peer);
  const trusted = { trusted: true, reason: null };
  const here = { who: "This computer", via: "here", ...trusted };
  const bob = { who: "bob@example.com", via: "tailscale", ...trusted };

  assert.deepEqual(who("127.0.0.1"), here);
  // Tailscale Serve comes from this computer too, and is not it.
  const served = {
    host: "studio.tail1.ts.net",
    "x-forwarded-for": "100.64.0.9",
    "tailscale-user-login": "bob@example.com",
  };
  assert.deepEqual(who("127.0.0.1", served), bob);
  // Any other proxy passes on whatever login its visitor writes.
  assert.equal(who("127.0.0.1", { ...served, host: "localhost" }), null);
  // Funnel visitors have no login.
  assert.equal(who("127.0.0.1", { "x-forwarded-for": "8.8.8.8" }), null);
  assert.equal(who("127.0.0.1", { "tailscale-funnel-request": "?1" }), null);
  assert.equal(who("127.0.0.1", { host: "studio.tail1.ts.net" }), null);

  // An address alone proves nothing: other networks use the same ones.
  assert.equal(who("100.64.0.9"), null);
  assert.equal(who("192.168.1.5", {}, bob.who), null);
  // A peer cannot borrow a login. Without a network device it looks local.
  const forged = { "tailscale-user-login": "ann@example.com" };
  for (const address of ["100.64.0.9", "127.0.0.1"])
    assert.deepEqual(who(address, forged, bob.who), bob);
});

test("only neighbours on a private network are near", () => {
  const at = (address: string, cidr: string, mac = "a:b", internal = false) =>
    ({
      address,
      cidr: `${address}/${cidr}`,
      mac,
      internal,
      family: address.includes(":") ? "IPv6" : "IPv4",
    }) as never;
  const none = "00:00:00:00:00:00";
  const lan = lanOf({
    lo0: [at("127.0.0.1", "8", none, true)],
    en0: [
      at("192.168.1.110", "24"),
      at("fe80::1", "64"),
      at("2001:db8:1::5", "64"),
    ],
    en7: [at("203.0.113.9", "24"), at("2001:db8:9::5", "64")], // Hosted.
    awdl0: [at("fe80::2", "64")], // AirDrop.
    utun4: [at("100.113.1.2", "32", none), at("10.8.0.2", "24", none)],
  });
  for (const address of [
    "192.168.1.7",
    "::ffff:192.168.1.7",
    "fe80::9%en0",
    "2001:db8:1::77",
  ])
    assert.equal(lan.has(address), true, address);
  for (const address of [
    "192.168.69.7",
    "10.8.0.9",
    "203.0.113.7",
    "8.8.8.8",
    "fe80::9%awdl0",
    "fe80::9",
    "2001:db8:9::7",
    "2001:db8:2::7",
    "127.0.0.1",
    "100.113.1.2",
    undefined,
  ])
    assert.equal(lan.has(address), false, address);
  assert.deepEqual(lan.hosts, ["192.168.1.110", "[2001:db8:1::5]"]);
});

test("a busy computer keeps nobody out who may come in", async () => {
  const BOB =
    '{"Node":{"Name":"phone.tail1.ts.net."},"UserProfile":{"LoginName":"bob@example.com"}}';
  const says: Record<string, Effect.Effect<string>> = {
    status: Effect.never,
    whois: Effect.never,
  };
  const spawner = {
    string: ({ args }: { args: string[] }) =>
      Effect.suspend(() => says[args[0]!]!),
  };
  await Effect.gen(function* () {
    const access = yield* Access;
    /** What somebody is told, and after how many seconds. */
    const visit = Effect.fnUntraced(function* (address: string, host: string) {
      const source = { socket: { remoteAddress: address, remotePort: 5000 } };
      const asked = yield* Effect.forkChild(
        access.admit({ method: "GET", headers: { host }, source } as never),
      );
      let seconds = 0;
      yield* Effect.yieldNow;
      while (asked.pollUnsafe() === undefined && seconds < 60) {
        yield* TestClock.adjust("1 second");
        seconds++;
      }
      const exit = yield* Fiber.await(asked);
      return Exit.isSuccess(exit)
        ? [exit.value.who, seconds]
        : [(yield* Effect.flip(exit)).status, seconds];
    });
    const bob = () => visit("100.64.0.9", "studio");

    // Tailscale has said nothing yet. This computer does not wait for it.
    assert.deepEqual(yield* visit("127.0.0.1", "localhost"), [
      "This computer",
      0,
    ]);
    assert.deepEqual(yield* bob(), [503, 3]);
    // It takes long to say who comes.
    yield* TestClock.adjust("2 seconds");
    says.status = Effect.succeed(status({}));
    says.whois = Effect.delay(Effect.succeed(BOB), "10 seconds");
    assert.deepEqual(yield* bob(), ["bob@example.com", 10]);
    // It does not answer any more, but has named this device before.
    yield* TestClock.adjust("2 minutes");
    says.status = says.whois = Effect.never;
    assert.deepEqual(yield* bob(), ["bob@example.com", 6]);
    assert.equal((yield* visit("100.64.0.10", "studio"))[0], 503);
    // Without a network device it knows only a port, which others get later.
    yield* TestClock.adjust("2 minutes");
    says.status = Effect.succeed(status({}, { TUN: false }));
    says.whois = Effect.succeed(BOB);
    const relayed = () => visit("127.0.0.1", "studio");
    assert.deepEqual(yield* relayed(), ["bob@example.com", 0]);
    yield* TestClock.adjust("2 minutes");
    says.whois = Effect.never;
    assert.deepEqual(yield* relayed(), [503, 20]);
    // It answers, and the device is gone.
    yield* TestClock.adjust("2 minutes");
    says.status = Effect.succeed(status({}));
    says.whois = Effect.succeed("peer not found");
    assert.deepEqual(yield* bob(), [403, 0]);
  }).pipe(
    Effect.provide(
      Access.layer.pipe(
        Layer.provide(
          Layer.succeed(
            ChildProcessSpawner.ChildProcessSpawner,
            spawner as never,
          ),
        ),
        Layer.provide(Layer.succeed(Env, { own: "/nowhere" } as never)),
        Layer.provideMerge(TestClock.layer()),
      ),
    ),
    Effect.runPromise,
  );
});
