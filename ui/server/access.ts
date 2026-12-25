// Who asks, and what they may do. This computer and everybody on its tailnet may
// change things, others in the same network may look, everybody else gets
// nothing. Guests with a link come in elsewhere, see share.ts.
import { NodeHttpServerRequest } from "@effect/platform-node";
import { Cache, Context, Duration, Effect, Exit, Layer, Schema } from "effect";
import type { HttpServerRequest } from "effect/http";
import { ChildProcess, ChildProcessSpawner } from "effect/process";
import { readFileSync } from "node:fs";
import { BlockList, isIPv4, isIPv6 } from "node:net";
import { networkInterfaces } from "node:os";
import { join } from "node:path";
import { Refused, type Asker } from "./api.ts";
import { Env } from "./env.ts";
import { localName } from "./names.ts";

const loopback = new BlockList();
loopback.addSubnet("127.0.0.0", 8);
loopback.addAddress("::1", "ipv6");
const tailnet = new BlockList();
tailnet.addSubnet("100.64.0.0", 10);
tailnet.addSubnet("fd7a:115c:a1e0::", 48, "ipv6");
// An IPv6 check also covers IPv4 addresses written as ::ffff:127.0.0.1.
const within = (list: BlockList, address: string | undefined) => {
  const plain = address?.split("%")[0] ?? "";
  return isIPv4(plain)
    ? list.check(plain)
    : isIPv6(plain) && list.check(plain, "ipv6");
};
/** Known without asking anybody. Neighbours depend on `lan`. */
export const mayConnect = (address: string | undefined) =>
  within(loopback, address) || within(tailnet, address);

const home = new BlockList();
home.addSubnet("10.0.0.0", 8);
home.addSubnet("172.16.0.0", 12);
home.addSubnet("192.168.0.0", 16);
/** What no website ever sees as a visitor's address. */
const special = new BlockList();
special.addSubnet("0.0.0.0", 8);
special.addSubnet("127.0.0.0", 8);
special.addSubnet("169.254.0.0", 16);
special.addSubnet("192.0.0.0", 24);
special.addSubnet("198.18.0.0", 15);
special.addSubnet("224.0.0.0", 3);
const isPublic = (address: string) =>
  isIPv4(address) &&
  ![home, special, tailnet].some((list) => list.check(address));

/**
 * The networks this machine is plugged into: every interface with a private
 * IPv4 address, and the IPv6 neighbours on it. Tunnels have no MAC address, and
 * a machine with only public addresses has strangers for neighbours.
 */
export function lanOf(interfaces: ReturnType<typeof networkInterfaces>) {
  const list = new BlockList();
  const links = new Set<string>();
  const hosts: string[] = [];
  for (const [name, all = []] of Object.entries(interfaces)) {
    const own = all.filter(
      (a) =>
        !a.internal &&
        a.mac !== "00:00:00:00:00:00" &&
        (a.family === "IPv6" || within(home, a.address)),
    );
    if (!own.some((a) => a.family === "IPv4")) continue;
    links.add(name);
    for (const a of own) {
      // The first are known by their link instead.
      if (a.address.startsWith("fe80:") || !a.cidr) continue;
      const v6 = a.family === "IPv6";
      list.addSubnet(
        a.address,
        Number(a.cidr.split("/")[1]),
        v6 ? "ipv6" : "ipv4",
      );
      hosts.push(v6 ? hostOf(`[${a.address}]`)! : a.address);
    }
  }
  return {
    /** This machine's own addresses there, as they stand in a URL. */
    hosts,
    has: (address: string | undefined) =>
      /^fe[89ab].:/i.test(address ?? "")
        ? links.has(address!.split("%")[1] ?? "")
        : within(list, address),
  };
}

/** This machine as Tailscale knows it. */
export type Self = {
  /** Its names and addresses, as they stand in a URL. */
  hosts: string[];
  /** The short name and the address, to show. */
  name: string | null;
  ip: string | null;
  /** Without a network device, tailnet peers arrive from 127.0.0.1. */
  tun: boolean;
  /** As websites see it. Null when unknown or behind an exit node. */
  publicIp: string | null;
};

const hostOf = (text: string) => {
  try {
    const url = new URL("http://" + text);
    return url.username || url.pathname !== "/"
      ? null
      : url.hostname.replace(/\.$/, "");
  } catch {
    return null;
  }
};
const isLocalName = (host: string | null) =>
  host === "localhost" ||
  host?.endsWith(".localhost") ||
  host === "127.0.0.1" ||
  host === "[::1]";

type Headers = Record<string, string | undefined>;
const PROXY =
  /^(tailscale-|x-forwarded-|x-real-ip$|x-client-ip$|forwarded$|via$)/;

/**
 * Whether the request may come from the page itself, or why not. A foreign
 * site can point its name at this machine or send a form here, but it cannot
 * choose Host or Origin.
 */
export function refuse(
  { method, headers }: { method: string; headers: Headers },
  /** Its names and addresses for this visitor, besides localhost. */
  hosts: readonly string[] = [],
): string | null {
  const host = hostOf(headers.host ?? "");
  if (host === null || !(isLocalName(host) || hosts.includes(host)))
    return "This address does not belong to the dashboard. Open it as http://miner.localhost on this computer, or by the computer's name in the local network or in Tailscale.";
  if (method === "GET" || method === "HEAD") return null;
  let origin: string | undefined;
  try {
    origin = new URL(headers.origin ?? "").host;
  } catch {
    // Missing, or "null" for a page that hides where it comes from.
  }
  if (origin !== headers.host?.toLowerCase())
    return "Changes are accepted only from the dashboard's own page.";
  const type = headers["content-type"]?.split(";")[0]!.trim().toLowerCase();
  return type === "application/json" ||
    type === "application/zip" ||
    type === "application/yaml"
    ? null
    : "Send JSON, a ZIP or a YAML file.";
}

/** Who sent an acceptable request, or null for nobody we may show anything. */
export function identify(
  { address, headers }: { address: string | undefined; headers: Headers },
  /** The login or device behind the socket, or null when no tailnet peer is. */
  peer: string | null,
): Asker | null {
  const trusted = (who: string, via: Asker["via"]): Asker => ({
    who,
    via,
    trusted: true,
    reason: null,
  });
  // Before any header: a peer that seems local can write its own.
  if (peer && (within(tailnet, address) || within(loopback, address)))
    return trusted(peer, "tailscale");
  if (!within(loopback, address)) return null;
  const local = isLocalName(hostOf(headers.host ?? ""));
  // Tailscale Serve and other proxies also come from this computer. Serve lets
  // nobody else write the login. A proxy that rewrites the name is caught here,
  // one that keeps it is not: see the warning in docs/dashboard.md.
  if (Object.keys(headers).some((name) => PROXY.test(name))) {
    const login = headers["tailscale-user-login"];
    return login && !local ? trusted(login, "tailscale") : null;
  }
  return local ? trusted("This computer", "here") : null;
}

const Status = Schema.fromJsonString(
  Schema.Struct({
    TUN: Schema.optional(Schema.Boolean),
    BackendState: Schema.Literal("Running"),
    Self: Schema.Struct({
      DNSName: Schema.String,
      TailscaleIPs: Schema.Array(Schema.String),
      Addrs: Schema.optional(Schema.NullOr(Schema.Array(Schema.String))),
    }),
    ExitNodeStatus: Schema.optional(Schema.Unknown),
  }),
);
const Whois = Schema.fromJsonString(
  Schema.Struct({
    Node: Schema.Struct({
      Name: Schema.String,
      Tags: Schema.optional(Schema.NullOr(Schema.Array(Schema.String))),
    }),
    UserProfile: Schema.Struct({ LoginName: Schema.String }),
  }),
);
const Rules = Schema.fromJsonString(
  Schema.Struct({ lan: Schema.optional(Schema.Boolean) }),
);

/** Null when Tailscale says that it is off, so nobody can come through it. */
export const parseSelf = (text: string): Self | null => {
  if (
    /"BackendState": *"(?!Running")/.test(text) ||
    /failed to connect to local tailscaled(?!.*appears to be running)/s.test(
      text,
    )
  )
    return null;
  const {
    TUN,
    Self: self,
    ExitNodeStatus,
  } = Schema.decodeUnknownSync(Status)(objectIn(text));
  const name = self.DNSName.replace(/\.$/, "").toLowerCase();
  return {
    hosts: [
      ...(name ? [name, name.split(".")[0]!] : []),
      ...self.TailscaleIPs.map((ip) => hostOf(isIPv6(ip) ? `[${ip}]` : ip)!),
    ],
    name: name.split(".")[0] || null,
    ip: self.TailscaleIPs[0] ?? null,
    tun: TUN !== false,
    publicIp: ExitNodeStatus
      ? null
      : (self.Addrs?.map((a) => a.replace(/:\d+$/, "")).find(isPublic) ?? null),
  };
};
/** Tailscale may warn about its version around the answer. */
const objectIn = (text: string) =>
  text.slice(text.indexOf("{"), text.lastIndexOf("}") + 1);
/** The login, or the name of a tagged device. Null for no peer's socket. */
export const parsePeer = (text: string): string | null => {
  if (/^peer not found$/m.test(text)) return null;
  const { Node: node, UserProfile } = Schema.decodeUnknownSync(Whois)(
    objectIn(text),
  );
  return node.Tags?.length
    ? node.Name.replace(/\.$/, "")
    : UserProfile.LoginName;
};

/** Nobody is refused because of it: a page asks again by itself, see web.ts. */
const SLOW = new Refused({
  status: 503,
  message:
    "The mining computer is busy and has not said yet who you are. Try again in a moment.",
});

const COMMANDS = [
  "/opt/homebrew/bin/tailscale",
  "/usr/local/bin/tailscale",
  "/Applications/Tailscale.app/Contents/MacOS/Tailscale",
  "/usr/bin/tailscale",
];

export class Access extends Context.Service<
  Access,
  {
    /** Refuses a request from outside, and says who sent any other. */
    admit(
      request: HttpServerRequest.HttpServerRequest,
    ): Effect.Effect<Asker, Refused>;
    readonly self: Effect.Effect<Self | null>;
    /** This computer's name in its network, without ".local". */
    readonly name: Effect.Effect<string | null>;
    /** Its addresses there, or null when nobody there may look. */
    readonly near: Effect.Effect<string[] | null>;
    /** Sockets from anywhere else are closed before a byte is read. */
    mayConnect(address: string | undefined): boolean;
  }
>()("dashboard/Access") {
  static readonly layer = Layer.effect(
    Access,
    Effect.gen(function* () {
      const env = yield* Env;
      const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
      const file = join(env.own, "access.json");
      const ask = <A>(
        command: string,
        args: string[],
        parse: (json: string) => A,
        time: Duration.Input = "3 seconds",
      ) =>
        spawner
          .string(
            ChildProcess.make(command, args, {
              // The app's own binary opens a window without it.
              env: { TAILSCALE_BE_CLI: "1" },
              extendEnv: true,
            }),
            // What is wrong is only there; the exit code is not looked at.
            { includeStderr: true },
          )
          .pipe(
            Effect.timeout(time),
            Effect.flatMap((json) => Effect.try(() => parse(json))),
          );

      type Known = { command: string; self: Self };
      let last: Known | null = null;
      // Asked again every minute, and only when somebody opens a page. Undefined
      // when it is not known yet: Tailscale did not answer in time.
      const status = yield* Cache.makeWith(
        Effect.fnUntraced(function* (): Effect.fn.Return<
          Known | null | undefined
        > {
          for (const command of COMMANDS) {
            const self = yield* ask(
              command,
              ["status", "--json", "--peers=false"],
              parseSelf,
            ).pipe(
              Effect.catch((e) =>
                Effect.succeed(
                  e._tag === "PlatformError" && e.reason._tag === "NotFound"
                    ? null
                    : undefined,
                ),
              ),
            );
            // No answer is not gone: peers may still come in.
            if (self === undefined) return last ?? undefined;
            if (self) return (last = { command, self });
          }
          return (last = null);
        }),
        {
          capacity: 1,
          timeToLive: (exit) =>
            Exit.isSuccess(exit) && exit.value !== undefined
              ? "1 minute"
              : "1 second",
        },
      );
      const known = Cache.get(status, "status");
      // A busy computer can take long to say who comes. That is no reason to
      // turn away a device it has already named. A relayed one has no address of
      // its own, and somebody else may get its port.
      const met = new Map<string, string>();
      const peers = yield* Cache.makeWith(
        Effect.fnUntraced(function* (socket: string) {
          const tailscale = yield* known;
          if (!tailscale) return null;
          return yield* ask(
            tailscale.command,
            ["whois", "--json", socket],
            parsePeer,
            met.has(socket) ? "3 seconds" : "20 seconds",
          ).pipe(
            Effect.tap((peer) =>
              Effect.sync(() =>
                peer && within(tailnet, socket)
                  ? met.set(socket, peer)
                  : met.delete(socket),
              ),
            ),
            Effect.catch((e) => {
              const peer = met.get(socket);
              return peer ? Effect.succeed(peer) : Effect.fail(e);
            }),
          );
        }),
        {
          capacity: 256,
          timeToLive: (exit) =>
            Exit.isSuccess(exit) && exit.value ? "1 minute" : "1 second",
        },
      );
      // Read at every request, so a change needs no restart. A broken file
      // shuts the network out.
      let wrong = "";
      const lan = () => {
        try {
          return (
            Schema.decodeUnknownSync(Rules)(readFileSync(file, "utf8")).lan ??
            true
          );
        } catch (e) {
          if ((e as NodeJS.ErrnoException).code === "ENOENT") return true;
          // Once: strangers must not be able to fill the log.
          if (wrong !== (wrong = String(e)))
            console.warn(
              `${file} cannot be used: the local network is shut out.`,
              wrong,
            );
          return false;
        }
      };
      const near = () => (lan() ? lanOf(networkInterfaces()) : null);
      const name = yield* Effect.cachedWithTTL(
        Effect.provideService(
          localName,
          ChildProcessSpawner.ChildProcessSpawner,
          spawner,
        ),
        "1 minute",
      );

      return Access.of({
        self: Effect.map(known, (k) => k?.self ?? null),
        name,
        near: Effect.sync(() => near()?.hosts ?? null),
        mayConnect: (address) =>
          mayConnect(address) || (near()?.has(address) ?? false),
        admit: Effect.fnUntraced(function* (request) {
          const incoming = NodeHttpServerRequest.toIncomingMessage(request);
          const { remoteAddress, remotePort } = incoming.socket;
          if (!mayConnect(remoteAddress)) {
            // Anybody in the network can answer for a .local name, and so point
            // a foreign page at it: it counts only here, where nobody can
            // change anything.
            const lan = near();
            const hosts = lan?.has(remoteAddress) && lan.hosts;
            const own = yield* name;
            const denied = hosts
              ? refuse(request, own ? [...hosts, own + ".local"] : hosts)
              : "The local network may not look at this dashboard.";
            if (denied)
              return yield* new Refused({ status: 403, message: denied });
            return {
              who: "Local network",
              via: "network",
              trusted: false,
              reason:
                "The local network can only look. Make changes on the mining computer, or over Tailscale.",
            };
          }
          // This computer itself does not wait for Tailscale.
          const here =
            within(loopback, remoteAddress) &&
            isLocalName(hostOf(request.headers.host ?? ""));
          const tailscale = here ? null : yield* known;
          if (tailscale === undefined) return yield* SLOW;
          const self = tailscale?.self;
          const denied = refuse(request, self?.hosts);
          if (denied)
            return yield* new Refused({ status: 403, message: denied });
          const address = remoteAddress?.replace(/^::ffff:(?=\d+\.)/i, "");
          // A device keeps its address; only a relayed one needs its port.
          const socket = within(tailnet, address)
            ? address
            : self?.tun === false && address && isIPv4(address)
              ? `${address}:${remotePort}`
              : undefined;
          const peer = socket
            ? yield* Effect.mapError(Cache.get(peers, socket), () => SLOW)
            : null;
          const asker = identify({ address, headers: request.headers }, peer);
          return (
            asker ??
            (yield* new Refused({
              status: 403,
              message:
                "The dashboard cannot tell who you are. Open it on the mining computer, or from a device in the same local or Tailscale network.",
            }))
          );
        }),
      });
    }),
  );
}
