// Where the mining node lives and how to reach it. Read once at the start.
import { Config, Context, Effect, Layer } from "effect";
import { homedir } from "node:os";
import { dirname, join, resolve } from "node:path";

export class Env extends Context.Service<
  Env,
  {
    /** The installation: config.yaml, counties/, data/. */
    readonly root: string;
    readonly config: string;
    readonly data: string;
    /** The dashboard's own folder. Nothing else here is ever written. */
    readonly own: string;
    readonly admin: string;
    readonly ingress: string;
    readonly workerPort: number;
    readonly port: number;
    /** Also listen here, on every interface; 0 turns it off. */
    readonly publicPort: number;
    /** The same with HTTPS, for the name in the local network. */
    readonly tlsPort: number;
    readonly readOnly: boolean;
    readonly version: string;
  }
>()("dashboard/Env") {
  static readonly layer = Layer.effect(
    Env,
    Effect.gen(function* () {
      const config = resolve(
        yield* Config.String("MINING_CONFIG").pipe(
          Config.withDefault(
            join(homedir(), ".local/share/elephant-miner/config.yaml"),
          ),
        ),
      );
      const port = (name: string, or: number) =>
        Config.Port(name).pipe(Config.withDefault(or));
      const root = dirname(config);
      const publicPort = yield* Config.Int("DASHBOARD_PUBLIC_PORT").pipe(
        Config.withDefault(80),
      );
      return Env.of({
        root,
        config,
        data: join(root, "data"),
        own: resolve(
          yield* Config.String("DASHBOARD_DATA").pipe(
            Config.withDefault(join(root, "dashboard")),
          ),
        ),
        admin: `http://127.0.0.1:${yield* port("MINING_RESTATE_ADMIN_PORT", 19070)}`,
        ingress: `http://127.0.0.1:${yield* port("MINING_RESTATE_INGRESS_PORT", 18080)}`,
        workerPort: yield* port("MINING_WORKER_PORT", 19080),
        port: yield* port("DASHBOARD_PORT", 18888),
        publicPort,
        // Whoever closed the other one did not ask for this one.
        tlsPort: yield* Config.Int("DASHBOARD_TLS_PORT").pipe(
          Config.withDefault(publicPort && 443),
        ),
        readOnly: yield* Config.Boolean("DASHBOARD_READ_ONLY").pipe(
          Config.withDefault(false),
        ),
        version: process.env.DASHBOARD_VERSION ?? "dev",
      });
    }),
  );
}
