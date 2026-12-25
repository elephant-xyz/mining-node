// Who asks, and what they may do. This computer and its owner may change
// things, other people on the tailnet may look, everybody else gets nothing.
import { NodeHttpServerRequest } from "@effect/platform-node";
import { Cache, Context, Effect, Exit, Layer, Schema } from "effect";
import type { HttpServerRequest } from "effect/http";
import { ChildProcess, ChildProcessSpawner } from "effect/process";
import { readFileSync } from "node:fs";
import { BlockList, isIPv4, isIPv6 } from "node:net";
import { join } from "node:path";
import { Refused, type Asker } from "./api.ts";
import { Env } from "./env.ts";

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
/** Sockets from anywhere else are closed before a byte is read. */
export const mayConnect = (address: string | undefined) =>
  within(loopback, address) || within(tailnet, address);

/** This machine as Tailscale knows it. */
export type Self = {
  /** Its names and addresses, as they stand in a URL. */
  hosts: string[];
  /** The login it belongs to, or null when it is tagged. */
  owner: string | null;
  /** Without a network device, tailnet peers arrive from 127.0.0.1. */
  tun: boolean;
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
  self: Self | null,
): string | null {
  const host = hostOf(headers.host ?? "");
  if (host === null || !(isLocalName(host) || self?.hosts.includes(host)))
    return "This address does not belong to the dashboard. Open it as http://miner.localhost on this computer, or by the computer's Tailscale name.";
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
    file,
  }: {
    self: Self | null;
    /** Whose socket it is, or null when it belongs to no tailnet peer. */
    peer: Peer | typeof UNSURE | null;
    allow: string[];
    /** Where `allow` comes from. */
    file: string;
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
      trusted,
      reason: trusted
        ? null
        : login === null
          ? "This device has a Tailscale tag instead of a user, so it can only look; make changes on the mining computer itself or from a device signed in by a user."
          : `To make changes, add "${login}" to the "allow" list in ${file} on the mining computer.`,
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
        trusted: false,
        reason:
          "Tailscale does not answer, so the dashboard cannot tell this computer from others. Try again in a minute, or restart Tailscale.",
      }
    : { who: "This computer", trusted: true, reason: null };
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
    }),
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
  Schema.Struct({ allow: Schema.Array(Schema.String) }),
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
  } = Schema.decodeUnknownSync(Status)(objectIn(text));
  const name = self.DNSName.replace(/\.$/, "").toLowerCase();
  return {
    hosts: [
      ...(name ? [name, name.split(".")[0]!] : []),
      ...self.TailscaleIPs.map((ip) => hostOf(isIPv6(ip) ? `[${ip}]` : ip)!),
    ],
    owner: self.Tags?.length ? null : (User[self.UserID]?.LoginName ?? null),
    tun: TUN !== false,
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
      const known = yield* Effect.cachedWithTTL(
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
      const allow = Effect.try(() => {
        let text: string;
        try {
          text = readFileSync(file, "utf8");
        } catch (e) {
          if ((e as NodeJS.ErrnoException).code === "ENOENT") return [];
          throw e;
        }
        return [...Schema.decodeUnknownSync(Allowed)(text).allow];
      }).pipe(
        Effect.catch((e) =>
          Effect.as(
            Effect.logWarning(`${file} cannot be used: nobody is allowed`, e),
            [],
          ),
        ),
      );

      return Access.of({
        self: Effect.map(known, (k) => (k && k !== UNSURE ? k.self : null)),
        admit: Effect.fnUntraced(function* (request) {
          const tailscale = yield* known;
          const self = tailscale === UNSURE ? null : (tailscale?.self ?? null);
          const denied = refuse(request, self);
          if (denied)
            return yield* new Refused({ status: 403, message: denied });
          const { remoteAddress, remotePort } =
            NodeHttpServerRequest.toIncomingMessage(request).socket;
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
            { self, peer, allow: yield* allow, file },
          );
          return (
            asker ??
            (yield* new Refused({
              status: 403,
              message:
                "The dashboard cannot tell who you are. Open it on the mining computer, or from a device in the same Tailscale network.",
            }))
          );
        }),
      });
    }),
  );
}
