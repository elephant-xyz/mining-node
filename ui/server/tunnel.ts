// The way in from outside: Cloudflare's cloudflared, which gives a listener on
// this computer a public https address without an account. It is fetched once,
// when somebody first shares the dashboard.
import { Context, Deferred, Effect, FileSystem, Layer, Stream } from "effect";
import type { Scope } from "effect";
import { ChildProcess, ChildProcessSpawner } from "effect/process";
import { createHash } from "node:crypto";
import { resolve4, resolveNs, Resolver } from "node:dns/promises";
import { existsSync } from "node:fs";
import { join } from "node:path";
import { download } from "../../src/dashboard.ts";
import { Refused } from "./api.ts";
import { Env } from "./env.ts";

// Cloudflare supports a version for a year: raise it now and then. Take the
// digest of the .tgz itself from GitHub's API. The one in the release notes
// belongs to the program inside.
export const VERSION = "2026.12.2";
const DIGESTS: Record<string, string> = {
  arm64: "9a01239dc2fbdb1af4b7ea7230db612069ae2e6a2ca4466ee70e18b04b7156e3",
  x64: "f64432dc7b116f78f70853900cc2bb2fd8bc2d9b38acd704b23dcdce2cacfa97",
};
const ZONE = "trycloudflare.com";

/** Ends with its input, so that it never outlives this server. */
const TIED = `exec 3<&0; (cat <&3 >/dev/null; kill $$) & exec "$@" 3<&- </dev/null`;

const failed = (message: string) => new Refused({ status: 502, message });

/**
 * Waits until the address is known everywhere. Whoever asks a normal resolver
 * too early is told "no such name" for a minute or more, so this asks the
 * zone's own servers, and nobody gets to see the address before.
 */
async function known(host: string, signal: AbortSignal) {
  const servers = await Promise.all(
    (await resolveNs(ZONE)).map((n) => resolve4(n)),
  );
  const zone = new Resolver({ timeout: 1500, tries: 1 });
  zone.setServers(servers.flat());
  while (!signal.aborted && !(await zone.resolve4(host).catch(() => null)))
    await new Promise((next) => setTimeout(next, 500));
}

export class Tunnel extends Context.Service<
  Tunnel,
  {
    /** Opens a public name for a Unix socket. `ended` fails when it is gone. */
    open(
      socket: string,
    ): Effect.Effect<
      { host: string; ended: Effect.Effect<never, Refused> },
      Refused,
      Scope.Scope
    >;
  }
>()("dashboard/Tunnel") {
  static readonly layer = Layer.effect(
    Tunnel,
    Effect.gen(function* () {
      const { own } = yield* Env;
      const fs = yield* FileSystem.FileSystem;
      const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
      const program = join(own, `cloudflared-${VERSION}`);

      const fetched = Effect.gen(function* () {
        if (existsSync(program)) return;
        const digest = DIGESTS[process.arch];
        if (process.platform !== "darwin" || !digest)
          return yield* failed("Sharing works only on a Mac.");
        const archive = yield* Effect.tryPromise(() =>
          download(
            `https://github.com/cloudflare/cloudflared/releases/download/${VERSION}/cloudflared-darwin-${process.arch === "x64" ? "amd64" : "arm64"}.tgz`,
            64 * 1024 * 1024,
          ),
        );
        if (createHash("sha256").update(archive).digest("hex") !== digest)
          return yield* failed(
            "The tunnel program from GitHub is not the one this dashboard knows. It was not used.",
          );
        const folder = yield* fs.makeTempDirectoryScoped({
          directory: own,
          prefix: "share-",
        });
        yield* fs.writeFile(join(folder, "tgz"), archive);
        yield* spawner.exitCode(
          ChildProcess.make("tar", [
            "-xzf",
            join(folder, "tgz"),
            "-C",
            folder,
            "cloudflared",
          ]),
        );
        for (const old of yield* fs.readDirectory(own))
          if (old.startsWith("cloudflared-")) yield* fs.remove(join(own, old));
        yield* fs.rename(join(folder, "cloudflared"), program);
      }).pipe(
        Effect.scoped,
        Effect.catchIf(
          (e) => !(e instanceof Refused),
          (e) =>
            Effect.andThen(
              Effect.logWarning("cloudflared cannot be fetched", e),
              failed("The tunnel program cannot be fetched from GitHub now."),
            ),
        ),
      );

      const open = Effect.fnUntraced(function* (socket: string) {
        yield* fetched;
        // Its own settings file: the operator may have others for cloudflared.
        const settings = socket + ".yml";
        yield* Effect.acquireRelease(
          fs.writeFileString(
            settings,
            `ingress: [{ service: ${JSON.stringify("unix:" + socket)} }]\n`,
          ),
          () => Effect.ignore(fs.remove(settings)),
        );
        const child = yield* spawner.spawn(
          ChildProcess.make(
            "/bin/sh",
            [
              "-c",
              TIED,
              "sh",
              program,
              "tunnel",
              "--no-autoupdate",
              "--config",
              settings,
              "--output",
              "json",
              // Asks for an address; the settings say where it leads.
              "--url",
              "http://unused.invalid",
              // It cannot be turned off. It knows the name, never the key.
              "--metrics",
              "127.0.0.1:0",
              "--grace-period",
              "1s",
            ],
            // None of ours: a TUNNEL_… variable would change what it does.
            {
              env: { HOME: own, PATH: "/usr/bin:/bin" },
              extendEnv: false,
              forceKillAfter: "5 seconds",
            },
          ),
        );
        const name = yield* Deferred.make<string>();
        let host: string | undefined;
        let last = "";
        // Read to its end, or it would stop at a full pipe.
        yield* child.stderr.pipe(
          Stream.decodeText(),
          Stream.splitLines,
          Stream.runForEach((line) => {
            last = line || last;
            host ??= /https:\/\/((?!api\.)[a-z0-9-]+\.trycloudflare\.com)/.exec(
              line,
            )?.[1];
            return host && line.includes("Registered tunnel connection")
              ? Deferred.succeed(name, host)
              : Effect.void;
          }),
          Effect.ignore,
          Effect.forkScoped,
        );
        const ended = child.exitCode.pipe(
          Effect.ignore,
          Effect.andThen(
            Effect.suspend(() => Effect.logWarning("cloudflared ended", last)),
          ),
          Effect.andThen(
            Effect.suspend(() =>
              failed(
                last.includes("status 429")
                  ? "Cloudflare gives this network no new link for now: it got too many. Try again in half an hour."
                  : "The tunnel to Cloudflare ended. Share again to get a new link.",
              ),
            ),
          ),
        );
        const found = yield* Effect.raceFirst(Deferred.await(name), ended);
        // A network that lets no question through gets the time it usually takes.
        yield* Effect.tryPromise((signal) => known(found, signal)).pipe(
          Effect.timeout("30 seconds"),
          Effect.ignore,
        );
        return { host: found, ended };
      });

      return Tunnel.of({
        open: (socket) =>
          open(socket).pipe(
            Effect.catchTag("PlatformError", (e) =>
              Effect.andThen(
                Effect.logWarning("cloudflared cannot be started", e),
                failed("The tunnel cannot be started."),
              ),
            ),
          ),
      });
    }),
  );
}
