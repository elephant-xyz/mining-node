// The computer the node runs on: who uses its processor, memory, network and
// disk. The counters are cumulative, so an average between two readings is
// exact however far apart they are.
import { Effect, Layer } from "effect";
import { ChildProcess, ChildProcessSpawner } from "effect/process";
import { statfs } from "node:fs/promises";
import { COMPONENTS, type Machine } from "../../shared/contract.ts";
import { Env } from "../env.ts";
import { History, MINUTE, type Point } from "../history.ts";
import { Live } from "../live.ts";
import { readLinux } from "./machine/linux.ts";
import { NETTOP, parseMac, parseNettop, SCRIPT } from "./machine/mac.ts";
import {
  between,
  byComponent,
  carry,
  NETTOP_SECONDS,
  networkBetween,
  ratesBetween,
  rolesOf,
  type Flow,
  type Reading,
} from "./machine/usage.ts";

const mac = process.platform === "darwin";

const each = <T>(values: T, round: (n: number) => number): T =>
  typeof values === "number"
    ? (round(values) as T)
    : (Object.fromEntries(
        Object.entries(values as object).map(([k, v]) => [k, each(v, round)]),
      ) as T);
const twoDigits = (n: number) => Number(n.toPrecision(2));
/** As exact as the page shows it: the rest would be sent and never seen. */
export const readable = (m: Machine): Machine => ({
  at: Math.round(m.at / 1000) * 1000,
  clusters: m.clusters.map((c) => ({
    ...c,
    cores: c.cores.map((busy) => Math.round(busy * 50) / 50),
  })),
  cpu: each(m.cpu, (n) => Math.round(n * 100) / 100),
  memory: {
    ...m.memory,
    used: Math.round(m.memory.used / 50e6) * 50e6,
    parts: each(m.memory.parts, (n) => Math.round(n / 10e6) * 10e6),
  },
  network: each(m.network, twoDigits),
  disk: each(m.disk, twoDigits),
});

export const machine = Layer.effectDiscard(
  Effect.gen(function* () {
    const env = yield* Env;
    const live = yield* Live;
    const history = yield* History;
    const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;

    const run = (command: string, args: string[]) =>
      spawner
        .string(ChildProcess.make(command, args))
        .pipe(Effect.timeout("20 seconds"));
    const reading = mac
      ? Effect.map(run("/usr/bin/perl", ["-e", SCRIPT]), (text) =>
          parseMac(text),
        )
      : Effect.sync(readLinux);

    let last: Reading | undefined;
    let remembered: Reading | undefined;
    let measured: Reading | undefined;
    let flows: Flow[] | undefined;
    let network: Machine["network"] = {
      rx: 0,
      tx: 0,
      parts: byComponent(() => ({ rx: 0, tx: 0 })),
    };

    const sample = Effect.gen(function* () {
      // Too soon after the last one to tell anything.
      if (last && Date.now() - last.at < 1000) return;
      const now = carry(last, yield* reading);
      const before = last;
      last = now;
      measured ??= now;
      remembered ??= now;
      if (!before) return;
      const roles = rolesOf(now.processes, { ...env, pid: process.pid });

      // The total covers the same time as nettop's parts; without nettop (no
      // viewer, not a Mac, or it failed) all of it is "other".
      if (flows || !mac || now.at - measured.at > 3 * NETTOP_SECONDS * 1000) {
        network = networkBetween(measured, now, roles, flows ?? []);
        measured = now;
        flows = undefined;
      }
      yield* live.set(
        "machine",
        readable({ at: now.at, network, ...between(before, now, roles) }),
      );

      const since = remembered;
      if (Math.floor(now.at / MINUTE) === Math.floor(since.at / MINUTE)) return;
      remembered = now;
      const { cpu, memory, disk } = between(since, now, roles);
      const net = ratesBetween(since.net, now.net, now.at - since.at);
      const points: Point[] = [
        ...COMPONENTS.flatMap((part): Point[] => [
          { metric: "cpu", part, value: cpu[part] },
          { metric: "memory", part, value: memory.parts[part] },
        ]),
        { metric: "network", part: "rx", value: net.rx },
        { metric: "network", part: "tx", value: net.tx },
        { metric: "diskIo", part: "read", value: disk.read },
        { metric: "diskIo", part: "write", value: disk.write },
      ];
      const free = yield* Effect.tryPromise(() => statfs(env.data)).pipe(
        Effect.map((s) => s.bavail * s.bsize),
        Effect.orElseSucceed(() => null),
      );
      if (free !== null) points.push({ metric: "diskFree", value: free });
      yield* history.add(points);
    });

    // A little under a minute, so that no minute of the history stays empty.
    yield* Effect.forkScoped(
      live.poll("machine", sample, {
        active: "2 seconds",
        idle: "55 seconds",
      }),
    );
    // Its input must stay an open pipe: without one nettop spins on the
    // processor. It ends by itself, even when this process is killed.
    if (mac)
      yield* Effect.forkScoped(
        live.poll(
          "nettop",
          Effect.map(run("/usr/bin/nettop", NETTOP), (text) => {
            flows = parseNettop(text);
          }),
          { active: "1 second" },
        ),
      );
  }),
);
