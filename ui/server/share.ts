// Shows the dashboard to somebody outside the tailnet for a few hours, through
// a link. Guests come in by a Unix socket that nothing but the tunnel uses.
// Behind it is a second set of routes that can only show, so no guest can be
// taken for the operator, whatever they send.
import { NodeHttpServer } from "@effect/platform-node";
import {
  ByteSize,
  Cause,
  Context,
  Deferred,
  Effect,
  FiberHandle,
  Layer,
  Option,
  type PlatformError,
  Schedule,
  type Scope,
} from "effect";
import {
  HttpIncomingMessage,
  HttpServer,
  HttpServerResponse,
  type HttpServerRequest,
} from "effect/http";
import { createHash, randomBytes, timingSafeEqual } from "node:crypto";
import { chmodSync, readdirSync, rmSync } from "node:fs";
import { createServer } from "node:http";
import { join } from "node:path";
import { Access } from "./access.ts";
import { Refused, type Asker } from "./api.ts";
import { Env } from "./env.ts";
import type { Fleet } from "./fleet.ts";
import type { History } from "./history.ts";
import { Live } from "./live.ts";
import { Tunnel } from "./tunnel.ts";

const COOKIE = "__Host-guest";
/** The key has 128 bits, so nobody comes close; this only ends the noise. */
const WRONG_KEYS = 100;
/** All guests together, so they cannot keep the miner's computer busy. */
const PER_MINUTE = 600;
const STREAMS = 20;

/** Everybody behind a link is the same guest. No header is looked at. */
export const GUEST = {
  who: "Guest",
  via: "link",
  trusted: false,
  reason: "This link is only for looking. It shows no records and no settings.",
} satisfies Asker;

const hash = (text: string) => createHash("sha256").update(text).digest();

// The key stands after the #, which browsers send to nobody: not to
// Cloudflare's logs, not to a chat that fetches a preview, not as a referrer.
const LANDING = `<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width"><meta name="color-scheme" content="light dark"><title>Mining Node</title><body style="font:16px/1.5 system-ui;margin:4rem auto;max-width:32rem;padding:0 1rem"><p id="say" role="status">Opening the dashboard…</p><noscript>This page needs JavaScript.</noscript><script src="/enter.js"></script></html>`;
const ENTER = `const key = location.hash.slice(1);
const say = (text) => { document.getElementById("say").textContent = text; };
history.replaceState(null, "", "/");
if (!key) say("Open the whole link you were given, or ask for a new one.");
else fetch("/enter", { method: "POST", body: key }).then(
  (r) => r.ok ? location.replace("/") : say("This link does not work any more. Ask for a new one."),
  () => say("The dashboard does not answer. Try again in a minute."));
`;

const text = (status: number, body: string, contentType = "text/plain") =>
  HttpServerResponse.text(body, { status, contentType });

/** Says who comes in, or fails with the answer for whoever may not. */
export type Pass = (
  request: HttpServerRequest.HttpServerRequest,
) => Effect.Effect<Asker, HttpServerResponse.HttpServerResponse, Scope.Scope>;

export const makeDoor = ({
  until,
  count,
  shut,
}: {
  until: number;
  /** Told how many look, each time that changes. */
  count: (guests: number) => Effect.Effect<void>;
  /** Ends the sharing. */
  shut: (why: string) => Effect.Effect<unknown>;
}) => {
  const key = randomBytes(16).toString("base64url");
  const right = hash(key);
  let wrong = 0;
  let guests = 0;
  let minute = 0;
  let asked = 0;
  // Hashes have one length, and comparing them tells nothing about the key.
  const fits = (given: string) =>
    Effect.suspend(() => {
      if (timingSafeEqual(hash(given), right)) return Effect.succeed(true);
      return ++wrong < WRONG_KEYS
        ? Effect.succeed(false)
        : Effect.as(
            shut("Sharing was stopped: somebody tried many wrong keys."),
            false,
          );
    });
  // The timer that ends it may be late after the computer has slept.
  const open = () => Date.now() < until;
  const admit = () =>
    Effect.suspend(() =>
      open()
        ? Effect.succeed(GUEST)
        : Effect.fail(
            new Refused({
              status: 410,
              message: "This link has ended. Ask for a new one.",
            }),
          ),
    );
  const pass: Pass = Effect.fnUntraced(function* (request) {
    yield* Effect.mapError(admit(), (e) => text(e.status, e.message));
    const now = Date.now();
    if (minute !== Math.floor(now / 60_000)) {
      minute = Math.floor(now / 60_000);
      asked = 0;
    }
    if (++asked > PER_MINUTE)
      return yield* Effect.fail(
        text(429, "Too many requests. Try again in a minute."),
      );
    const path = request.url.split("?")[0]!;
    if (request.method === "POST" && path === "/enter") {
      const given = yield* request.text.pipe(
        Effect.provideService(
          HttpIncomingMessage.MaxBodySize,
          ByteSize.bytes(200),
        ),
        Effect.orElseSucceed(() => ""),
      );
      return yield* Effect.fail(
        (yield* fits(given))
          ? HttpServerResponse.empty({
              status: 204,
              headers: {
                "set-cookie": `${COOKIE}=${key}; Path=/; Max-Age=${Math.floor((until - now) / 1000)}; Secure; HttpOnly; SameSite=Strict`,
              },
            })
          : text(403, "Wrong key."),
      );
    }
    if (request.method !== "GET" && request.method !== "HEAD")
      return yield* Effect.fail(text(405, "Guests can only look."));
    if (path === "/enter.js")
      return yield* Effect.fail(text(200, ENTER, "text/javascript"));
    const cookie = request.cookies[COOKIE];
    if (cookie === undefined || !(yield* fits(cookie)))
      return yield* Effect.fail(
        /^\/(api|assets)\//.test(path)
          ? text(401, "Open the link again.")
          : text(401, LANDING, "text/html"),
      );
    return GUEST;
  });
  /** Counts one who looks, until they go. */
  const watch = Effect.acquireRelease(
    Effect.suspend(() =>
      guests < STREAMS
        ? count(++guests)
        : Effect.fail(
            new Refused({
              status: 503,
              message: "Too many people look already.",
            }),
          ),
    ),
    () => Effect.suspend(() => count(--guests)),
  );
  return { key, open, admit, pass, watch };
};
export type Door = Pick<ReturnType<typeof makeDoor>, "open" | "pass" | "watch">;

/** What the guests' routes take from here. */
type Needs =
  | Env
  | Fleet
  | History
  | Live
  | Layer.Success<typeof NodeHttpServer.layerHttpServices>;

export class Share extends Context.Service<
  Share,
  {
    /** Makes a new link for so many hours, or ends the sharing with 0. */
    set(hours: number): Effect.Effect<void>;
  }
>()("dashboard/Share") {
  /** `routes` are what guests get. They live only while it is shared. */
  static readonly layer = (
    routes: (
      door: Door,
    ) => Layer.Layer<
      never,
      PlatformError.PlatformError,
      Needs | Access | HttpServer.HttpServer
    >,
  ) =>
    Layer.effect(
      Share,
      Effect.gen(function* () {
        const live = yield* Live;
        const tunnel = yield* Tunnel;
        const { own, readOnly } = yield* Env;
        // Left by a server that was killed. Nobody listens there any more.
        for (const name of readdirSync(own))
          if (name.startsWith("share-"))
            rmSync(join(own, name), { recursive: true });
        // One at a time: a new link ends the one before. Nothing is written
        // down, so a restart ends it too.
        const current = yield* FiberHandle.make<void, never>();
        // In the context of this layer. That of the operator's request, which
        // starts it, must never reach the requests of guests.
        const run = yield* FiberHandle.runtime(current)<Needs>();
        const off = (problem: string | null) =>
          live.set("share", { state: "off", problem });
        yield* readOnly ? live.set("share", null) : off(null);

        const share = Effect.fnUntraced(function* (hours: number) {
          yield* live.set("share", { state: "starting" });
          const until = Date.now() + hours * 3_600_000;
          const over = yield* Deferred.make<string>();
          let url = "";
          let guests = 0;
          const say = Effect.suspend(() =>
            url
              ? live.set("share", { state: "on", url, until, guests })
              : Effect.void,
          );
          const { key, admit, ...door } = makeDoor({
            until,
            count: (n) => {
              guests = n;
              return say;
            },
            shut: (why) => Deferred.succeed(over, why),
          });
          // A new name each time: a tunnel left from before finds nobody.
          const socket = join(own, `share-${randomBytes(4).toString("hex")}`);
          yield* Effect.addFinalizer(() =>
            Effect.sync(() => rmSync(socket, { force: true })),
          );
          // An upgraded connection would outlive closeAllConnections.
          const server = createServer({ shouldUpgradeCallback: () => false });
          yield* Layer.build(
            routes(door).pipe(
              Layer.provide([
                Layer.succeed(Access, {
                  admit,
                  self: Effect.succeed(null),
                  name: Effect.succeed(null),
                  near: Effect.succeed(null),
                  mayConnect: () => false,
                }),
                Layer.effect(
                  HttpServer.HttpServer,
                  Effect.map(
                    NodeHttpServer.make(() => server, {
                      path: socket,
                      gracefulShutdownTimeout: "1 second",
                    }),
                    HttpServer.make,
                  ),
                ),
              ]),
            ),
          );
          chmodSync(socket, 0o600);
          const { host, ended } = yield* tunnel
            .open(socket)
            .pipe(Effect.timeout("5 minutes"));
          // The first to go: whoever looks is cut off at once and cannot come
          // back, however long the tunnel takes to end.
          yield* Effect.addFinalizer(() =>
            Effect.sync(() => server.close().closeAllConnections()),
          );
          // Through the whole way, until our own door answers.
          yield* Effect.tryPromise(async (signal) => {
            const { status } = await fetch(`https://${host}/`, { signal });
            if (status !== 401) throw Error(`answered ${status}`);
          }).pipe(
            Effect.timeout("10 seconds"),
            Effect.retry({ times: 60, schedule: Schedule.spaced("1 second") }),
            Effect.raceFirst(ended),
          );
          url = `https://${host}/#${key}`;
          yield* say;
          return yield* Effect.raceFirst(
            Effect.raceFirst(Deferred.await(over), ended),
            Effect.as(Effect.sleep(until - Date.now()), null),
          );
        }, Effect.scoped);

        return Share.of({
          set: Effect.fnUntraced(function* (hours) {
            // Waits until the old link is dead before anything else.
            yield* FiberHandle.clear(current);
            yield* off(null);
            if (hours === 0) return;
            run(
              share(hours).pipe(
                Effect.matchCauseEffect({
                  onSuccess: off,
                  onFailure: (cause) => {
                    const e = Option.getOrNull(Cause.findErrorOption(cause));
                    return e instanceof Refused
                      ? off(e.message)
                      : Effect.andThen(
                          Effect.logWarning("Sharing failed", cause),
                          off("The link did not start to work. Try again."),
                        );
                  },
                }),
              ),
            );
          }),
        });
      }),
    );
}
