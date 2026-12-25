import assert from "node:assert/strict";
import { Effect, Layer, ManagedRuntime } from "effect";
import { ChildProcessSpawner } from "effect/process";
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
      UserID: 7,
      TailscaleIPs: ["100.127.42.52", "fd7a:115c:a1e0::552b:2a35"],
      Addrs: ["192.168.68.117:41641", "8.8.4.4:1090", "[2001:db8::1]:41641"],
      ...over,
    },
    User: { 7: { LoginName: "ann@example.com" } },
    ...more,
  });
const self = parseSelf(status({}))!;

test("only this computer and tailnet addresses get a connection", () => {
  for (const address of [
    "127.0.0.1",
    "::1",
    "::ffff:127.0.0.1",
    "100.64.0.1",
    "::ffff:100.127.42.52",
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

test("a tagged machine belongs to nobody", () => {
  assert.deepEqual(self, {
    hosts: [
      "studio.tail1.ts.net",
      "studio",
      "100.127.42.52",
      "[fd7a:115c:a1e0::552b:2a35]",
    ],
    name: "studio",
    ip: "100.127.42.52",
    owner: "ann@example.com",
    tun: true,
    publicIp: "8.8.4.4",
  });
  // Websites see the exit node instead.
  const away = status({}, { ExitNodeStatus: { ID: "n1", Online: true } });
  assert.equal(parseSelf(away)?.publicIp, null);
  assert.equal(parseSelf(status({ Addrs: null }))?.publicIp, null);
  assert.equal(parseSelf(status({ Tags: ["tag:shared"] }))?.owner, null);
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
    )?.login,
    null,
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
    "100.127.42.52",
    "[fd7a:115c:a1e0::552b:2a35]:80",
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

test("only this computer, its owner and listed logins are trusted", () => {
  const who = (
    address: string,
    headers: Record<string, string> = {},
    known: Partial<Parameters<typeof identify>[1]> = {},
  ) =>
    identify(
      { address, headers: { host: "localhost", ...headers } },
      { self, peer: null, allow: [], ...known },
    );
  const bob = { name: "phone", login: "bob@example.com" };
  const tagged = { ...self, owner: null };

  assert.equal(who("127.0.0.1")?.who, "This computer");
  assert.equal(who("127.0.0.1")?.trusted, true);
  // Tailscale Serve comes from this computer too, and is not it.
  const served = who("127.0.0.1", {
    "x-forwarded-for": "100.64.0.9",
    "tailscale-user-login": "bob@example.com",
  });
  assert.deepEqual(served, {
    who: "bob@example.com",
    via: "tailscale",
    trusted: false,
    reason:
      'To make changes, add "bob@example.com" to the "allow" list in access.json on the mining computer.',
  });
  // Funnel visitors and tagged devices have no login.
  assert.equal(who("127.0.0.1", { "x-forwarded-for": "8.8.8.8" }), null);
  assert.equal(who("127.0.0.1", { "tailscale-funnel-request": "?1" }), null);
  assert.equal(who("127.0.0.1", { host: "studio.tail1.ts.net" }), null);
  // Without a network device a peer looks local, but Tailscale knows better.
  assert.equal(who("127.0.0.1", {}, { peer: bob })?.trusted, false);

  // Such a peer can write any header, and may come while Tailscale is slow.
  const forged = { "tailscale-user-login": "ann@example.com" };
  assert.equal(who("127.0.0.1", forged, { peer: bob })?.who, bob.login);
  const unsure = { peer: "unsure" } as const;
  assert.equal(who("127.0.0.1", {}, unsure)?.trusted, false);
  assert.equal(who("127.0.0.1", forged, unsure), null);
  assert.equal(who("100.64.0.9", {}, unsure), null);

  assert.equal(who("100.64.0.9"), null);
  assert.equal(who("192.168.1.5", {}, { peer: bob }), null);
  assert.equal(who("100.64.0.9", {}, { peer: bob })?.trusted, false);
  // A peer cannot borrow a login.
  assert.equal(
    who(
      "100.64.0.9",
      { "tailscale-user-login": "ann@example.com" },
      { peer: bob },
    )?.who,
    "bob@example.com",
  );
  const listed = { peer: bob, self: tagged, allow: ["Bob@example.com"] };
  assert.equal(who("100.64.0.9", {}, listed)?.trusted, true);
  const ann = { name: "laptop", login: "ann@example.com" };
  assert.equal(who("100.64.0.9", {}, { peer: ann })?.trusted, true);
  assert.equal(
    who("100.64.0.9", {}, { peer: ann, self: tagged })?.trusted,
    false,
  );
  const ci = who("100.64.0.9", {}, { peer: { name: "ci", login: null } });
  assert.equal(ci?.trusted, false);
  assert.match(ci!.reason!, /tag instead of a user/);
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
      at("192.168.68.110", "24"),
      at("fe80::1", "64"),
      at("2001:db8:1::5", "64"),
    ],
    en7: [at("203.0.113.9", "24"), at("2001:db8:9::5", "64")], // Hosted.
    awdl0: [at("fe80::2", "64")], // AirDrop.
    utun4: [at("100.113.1.2", "32", none), at("10.8.0.2", "24", none)],
  });
  for (const address of [
    "192.168.68.7",
    "::ffff:192.168.68.7",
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
  assert.deepEqual(lan.hosts, ["192.168.68.110", "[2001:db8:1::5]"]);
});

test("a peer does not become this computer while Tailscale starts", async (t) => {
  let answer = '{"BackendState": "Stopped"}';
  let asked = 0;
  const runtime = ManagedRuntime.make(
    Access.layer.pipe(
      Layer.provide(
        Layer.succeed(ChildProcessSpawner.ChildProcessSpawner, {
          string: ({ args }: { args: string[] }) =>
            Effect.sync(() => {
              if (args[0] === "whois")
                return '{"Node":{"Name":"phone.tail1.ts.net."},"UserProfile":{"LoginName":"bob@example.com"}}';
              asked++;
              return answer;
            }),
        } as never),
      ),
      Layer.provide(Layer.succeed(Env, { own: "/nowhere" } as never)),
    ),
  );
  t.after(() => runtime.dispose());
  const ask = (socket: object) =>
    runtime.runPromise(
      Access.use((access) =>
        access.admit({
          method: "GET",
          headers: { host: "localhost" },
          source: { socket },
        } as never),
      ),
    );
  const connect = () => ({ remoteAddress: "127.0.0.1", remotePort: 5000 });
  const own = connect();
  assert.equal((await ask(own)).trusted, true);
  assert.equal((await ask(own)).trusted, true);
  const before = asked;
  await ask(own);
  assert.equal(asked, before);

  // It runs without a network device now: peers come in over loopback.
  answer = status({}, { TUN: false });
  const peer = await ask(connect());
  assert.deepEqual([peer.who, peer.trusted], ["bob@example.com", false]);
});
