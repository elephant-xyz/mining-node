// Who asks, and what they may do. This computer and its owner may change
// things, other people on the tailnet and in the same network may look,
// everybody else gets nothing.
import { NodeHttpServerRequest } from "@effect/platform-node";
import { Cache, Context, Effect, Exit, Layer, Schema } from "effect";
import type { HttpServerRequest } from "effect/http";
import { ChildProcess, ChildProcessSpawner } from "effect/process";
import { readFileSync } from "node:fs";
import type { Http2ServerRequest } from "node:http2";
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
  /** The login it belongs to, or null when it is tagged. */
  owner: string | null;
  /** Without a network device, tailnet peers arrive from 127.0.0.1. */
  tun: boolean;
  /** As websites see it. Null when unknown or behind an exit node. */
  publicIp: string | null;
};
/** `login` is null for a tagged device. */
export type Peer = { name: string; login: string | null };
/** Tailscale is there but did not answer. */
const UNSURE = "unsure" as const;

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
  {
    self,
    peer,
    allow,
  }: {
    self: Self | null;
    /** Whose socket it is, or null when it belongs to no tailnet peer. */
    peer: Peer | typeof UNSURE | null;
    allow: readonly string[];
  },
): Asker | null {
  const tailscale = (who: string, login: string | null): Asker => {
    const trusted =
      login !== null &&
      [self?.owner, ...allow].some(
        (known) => known?.toLowerCase() === login.toLowerCase(),
      );
    return {
      who,
      via: "tailscale",
      trusted,
      reason: trusted
        ? null
        : login === null
          ? "This device has a Tailscale tag instead of a user, so it can only look; make changes on the mining computer itself or from a device signed in by a user."
          : `To make changes, add "${login}" to the "allow" list in access.json on the mining computer.`,
    };
  };
  // Before any header: a peer that seems local can write its own.
  if (
    peer &&
    peer !== UNSURE &&
    (within(tailnet, address) || within(loopback, address))
  )
    return tailscale(peer.login ?? peer.name, peer.login);
  if (!within(loopback, address)) return null;
  // Tailscale Serve and other proxies also come from this computer.
  if (Object.keys(headers).some((name) => PROXY.test(name))) {
    const login = headers["tailscale-user-login"];
    return login && peer !== UNSURE ? tailscale(login, login) : null;
  }
  if (!isLocalName(hostOf(headers.host ?? ""))) return null;
  // It may be a peer that only seems local. Those may look too.
  return peer === UNSURE
    ? {
        who: "This computer",
        via: "here",
        trusted: false,
        reason:
          "Tailscale does not answer, so the dashboard cannot tell this computer from others. Try again in a minute, or restart Tailscale.",
      }
    : { who: "This computer", via: "here", trusted: true, reason: null };
}

const Node = Schema.Struct({
  Tags: Schema.optional(Schema.NullOr(Schema.Array(Schema.String))),
});
const Status = Schema.fromJsonString(
  Schema.Struct({
    TUN: Schema.optional(Schema.Boolean),
    BackendState: Schema.Literal("Running"),
    Self: Schema.Struct({
      ...Node.fields,
      DNSName: Schema.String,
      UserID: Schema.Number,
      TailscaleIPs: Schema.Array(Schema.String),
      Addrs: Schema.optional(Schema.NullOr(Schema.Array(Schema.String))),
    }),
    ExitNodeStatus: Schema.optional(Schema.Unknown),
    User: Schema.Record(
      Schema.String,
      Schema.Struct({ LoginName: Schema.String }),
    ),
  }),
);
const Whois = Schema.fromJsonString(
  Schema.Struct({
    Node: Schema.Struct({ ...Node.fields, Name: Schema.String }),
    UserProfile: Schema.Struct({ LoginName: Schema.String }),
  }),
);
const Allowed = Schema.fromJsonString(
  Schema.Struct({
    allow: Schema.optional(Schema.Array(Schema.String)),
    lan: Schema.optional(Schema.Boolean),
  }),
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
    User,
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
    owner: self.Tags?.length ? null : (User[self.UserID]?.LoginName ?? null),
    tun: TUN !== false,
    publicIp: ExitNodeStatus
      ? null
      : (self.Addrs?.map((a) => a.replace(/:\d+$/, "")).find(isPublic) ?? null),
  };
};
/** Tailscale may warn about its version around the answer. */
const objectIn = (text: string) =>
  text.slice(text.indexOf("{"), text.lastIndexOf("}") + 1);
/** Null for a socket that no peer has. */
export const parsePeer = (text: string): Peer | null => {
  if (/^peer not found$/m.test(text)) return null;
  const { Node: node, UserProfile } = Schema.decodeUnknownSync(Whois)(
    objectIn(text),
  );
  return {
    name: node.Name.replace(/\.$/, ""),
    login: node.Tags?.length ? null : UserProfile.LoginName,
  };
};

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
            Effect.timeout("3 seconds"),
            Effect.flatMap((json) => Effect.try(() => parse(json))),
          );

      type Known = { command: string; self: Self };
      let last: Known | null = null;
      // Asked again every minute, and only when somebody opens a page.
      const [known, forget] = yield* Effect.cachedInvalidateWithTTL(
        Effect.gen(function* (): Effect.fn.Return<
          Known | typeof UNSURE | null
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
                    : UNSURE,
                ),
              ),
            );
            // No answer is not gone: peers may still come in.
            if (self === UNSURE) return last ?? UNSURE;
            if (self) return (last = { command, self });
          }
          return (last = null);
        }),
        "1 minute",
      );
      const peers = yield* Cache.makeWith(
        Effect.fnUntraced(function* (socket: string) {
          const tailscale = yield* known;
          if (!tailscale || tailscale === UNSURE) return tailscale;
          return yield* ask(
            tailscale.command,
            ["whois", "--json", socket],
            parsePeer,
          );
        }),
        {
          capacity: 256,
          timeToLive: (exit) =>
            Exit.isSuccess(exit) && exit.value && exit.value !== UNSURE
              ? "1 minute"
              : "5 seconds",
        },
      );
      const met = new WeakSet<object>();
      // Read at every request, so a change needs no restart. A broken file
      // opens nothing.
      let wrong = "";
      const rules = () => {
        try {
          const { allow = [], lan = true } = Schema.decodeUnknownSync(Allowed)(
            readFileSync(file, "utf8"),
          );
          return { allow, lan };
        } catch (e) {
          if ((e as NodeJS.ErrnoException).code === "ENOENT")
            return { allow: [], lan: true };
          // Once: strangers must not be able to fill the log.
          if (wrong !== (wrong = String(e)))
            console.warn(`${file} cannot be used: nobody is allowed.`, wrong);
          return { allow: [], lan: false };
        }
      };
      const near = () => (rules().lan ? lanOf(networkInterfaces()) : null);
      const name = yield* Effect.cachedWithTTL(
        Effect.provideService(
          localName,
          ChildProcessSpawner.ChildProcessSpawner,
          spawner,
        ),
        "1 minute",
      );

      return Access.of({
        self: Effect.map(known, (k) => (k && k !== UNSURE ? k.self : null)),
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
          // Without a network device Tailscale hands its peers on as if they
          // were this computer. It may have started since the last answer, but
          // not before a connection that was already judged.
          const connection =
            (incoming as Partial<Http2ServerRequest>).stream?.session ??
            incoming.socket;
          if (within(loopback, remoteAddress) && !met.has(connection)) {
            met.add(connection);
            yield* forget;
          }
          const tailscale = yield* known;
          const self = tailscale === UNSURE ? null : (tailscale?.self ?? null);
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
          const peer =
            tailscale === UNSURE
              ? UNSURE
              : socket
                ? yield* Cache.get(peers, socket).pipe(
                    Effect.orElseSucceed(() => UNSURE),
                  )
                : null;
          const asker = identify(
            { address, headers: request.headers },
            { self, peer, allow: rules().allow },
          );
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
