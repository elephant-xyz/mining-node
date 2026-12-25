// What this computer is called in its own network, and who else mines there.
import { Effect } from "effect";
import { ChildProcess, ChildProcessSpawner } from "effect/process";
import { hostname } from "node:os";
import type { Neighbour } from "../shared/contract.ts";

const run = (command: string, args: string[]) =>
  ChildProcessSpawner.ChildProcessSpawner.use((spawner) =>
    spawner.string(ChildProcess.make(command, args)),
  ).pipe(Effect.timeout("4 seconds"));

/**
 * macOS answers to this name plus ".local" by itself, and changes it when
 * another computer has the same.
 */
export const localName = (
  process.platform === "darwin"
    ? run("/usr/sbin/scutil", ["--get", "LocalHostName"])
    : Effect.sync(hostname)
).pipe(
  Effect.map(
    (text) => /^[a-z\d-]{1,63}$/.exec(text.trim().toLowerCase())?.[0] ?? null,
  ),
  Effect.orElseSucceed(() => null),
);

/**
 * Tells the network that a dashboard is here, until interrupted. The shell ends
 * dns-sd also when this process is killed: its input closes then.
 */
export const announce = (name: string, port: number) =>
  process.platform === "darwin"
    ? ChildProcessSpawner.ChildProcessSpawner.use((spawner) =>
        spawner.exitCode(
          ChildProcess.make(
            "/bin/sh",
            [
              "-c",
              '/usr/bin/dns-sd -R "$1" _elephant._tcp local "$2" & cat; kill $!',
              "sh",
              name,
              String(port),
            ],
            { stdin: "pipe", stdout: "ignore", stderr: "ignore" },
          ),
        ),
      )
    : Effect.void;

/** Anybody in the network can send this, so only plain names and ports pass. */
export const parseNodes = (zone: string, own: string | null): Neighbour[] =>
  [
    ...new Map(
      [
        ...zone.matchAll(
          /^\S+\._elephant\._tcp\s+SRV\s+\d+ \d+ (\d{1,5}) ([a-z\d-]{1,63})\.local\./gim,
        ),
      ].map(([, port, host]) => [host!.toLowerCase(), Number(port)] as const),
    ),
  ]
    .filter(([host, port]) => host !== own && port > 0 && port < 65536)
    .slice(0, 20)
    .map(([name, port]) => ({
      name,
      url: `http://${name}.local${port === 80 ? "" : `:${port}`}`,
    }));

/** The search itself never ends, so it gets a second and a half. */
export const findNodes = (own: string | null) =>
  process.platform === "darwin"
    ? run("/bin/sh", [
        "-c",
        "/usr/bin/dns-sd -Z _elephant._tcp local & sleep 1.5; kill $!",
      ]).pipe(
        Effect.map((zone) => parseNodes(zone, own)),
        Effect.orElseSucceed((): Neighbour[] => []),
      )
    : Effect.succeed<Neighbour[]>([]);
