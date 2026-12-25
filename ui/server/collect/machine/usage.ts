// Turns two readings of the counters into who used how much in between.
import { join } from "node:path";
import {
  COMPONENTS,
  type Component,
  type Machine,
  type Rate,
  type ReadWrite,
} from "../../../shared/contract.ts";

export type Process = {
  pid: number;
  ppid: number;
  args: string;
  /** Since its start; null when it ended before it could be asked. */
  usage: {
    /** Processor milliseconds. */
    self: number;
    /** The same for children that ended, their own children included. */
    children: number;
    memory: number;
    /** Tells two processes with the same number apart. */
    start: number;
    read: number;
    write: number;
  } | null;
};

/** Counters since the machine started. */
export type Reading = {
  /** Milliseconds since 1970. */
  at: number;
  cores: {
    user: number;
    nice: number;
    sys: number;
    irq: number;
    idle: number;
  }[];
  /** In order of speed. macOS numbers its cores from the slowest cluster up. */
  clusters: { name: string; size: number }[];
  processes: Process[];
  memory: Omit<Machine["memory"], "parts">;
  net: Rate;
  disk: ReadWrite;
};

/** Who a process belongs to, and who its finished children belonged to. */
type Role = { self: Component; children: Component | null };
const plain = (component: Component): Role => ({
  self: component,
  children: component,
});
// Its finished children are whole earlier runs of the node: not counted.
const SUPERVISOR: Role = { self: "node", children: null };
const APP: Role = { self: "node", children: "cli" };

/** Finds the node's processes by the folder it lives in and by ancestry. */
export function rolesOf(
  processes: readonly Process[],
  { root, data, pid: own }: { root: string; data: string; pid: number },
): Map<number, Role> {
  const cli = join(data, "publish/.elephant-cli/");
  const supervisor = join(root, "bin/supervisor.mjs");
  const releases = join(root, "releases/");
  const profile = `--user-data-dir=${join(root, "profiles/")}`;
  const byPid = new Map(processes.map((p) => [p.pid, p]));
  // A node started by hand can live anywhere, but it is what runs the CLI.
  const runsCli = new Set(
    processes.filter((p) => p.args.startsWith(cli)).map((p) => p.ppid),
  );
  const roles = new Map<number, Role>();
  const roleOf = (pid: number): Role => {
    const known = roles.get(pid);
    if (known) return known;
    roles.set(pid, plain("other"));
    const p = byPid.get(pid);
    if (!p) return roles.get(pid)!;
    const role = decide(p, roleOf(p.ppid));
    roles.set(pid, role);
    return role;
  };
  const decide = ({ pid, args }: Process, parent: Role): Role => {
    if (pid === own) return plain("dashboard");
    if (args.startsWith(cli) || args.includes("/elephant-cli/mac-ocr-"))
      return plain("cli");
    if (args.endsWith(supervisor)) return SUPERVISOR;
    if (args.includes(profile)) return plain("browser");
    if (/(^|\/)restate-server /.test(args) && args.includes(root))
      return plain("restate");
    // It compresses finished files in a process of its own.
    if (/\bsrc\/pack-car\.ts /.test(args)) return plain("node");
    // A child it is just starting still shows the node's own command.
    if (parent === APP)
      return plain(
        /chrom|camou|firefox|python/i.test(args) ? "browser" : "cli",
      );
    if (
      /\bsrc\/app\.ts$/.test(args) &&
      (parent === SUPERVISOR || args.includes(releases) || runsCli.has(pid))
    )
      return APP;
    return plain(parent.self);
  };
  for (const { pid } of processes) roleOf(pid);
  return roles;
}

/** Splits a total so that the parts add up to it: the rest is "other". */
export function split(
  total: number,
  parts: Partial<Record<Component, number>>,
  digits = 0,
): Record<Component, number> {
  const known = COMPONENTS.filter((c) => c !== "other");
  const part = (c: Component) => Math.max(0, parts[c] ?? 0);
  const sum = known.reduce((n, c) => n + part(c), 0);
  // The two are measured moments apart, so the parts can be a little too much.
  const scale = sum > total ? total / sum : 1;
  const unit = 10 ** digits;
  const round = (n: number) => Math.round(n * unit) / unit;
  return {
    ...(Object.fromEntries(
      known.map((c) => [c, round(part(c) * scale)]),
    ) as Record<Component, number>),
    other: round(Math.max(0, total - sum)),
  };
}

type Usage = NonNullable<Process["usage"]>;
type Parts = Partial<Record<Component, number>>;

function compare(
  before: readonly Process[],
  after: readonly Process[],
  roles: Map<number, Role>,
) {
  const cpu: Parts = {};
  const read: Parts = {};
  const write: Parts = {};
  const add = (parts: Parts, to: Component | null, n: number) => {
    if (to) parts[to] = (parts[to] ?? 0) + n;
  };
  const old = new Map(before.map((p) => [p.pid, p]));
  const now = new Map(after.map((p) => [p.pid, p]));
  const same = (a?: Process, b?: Process) =>
    a?.usage && b?.usage && a.usage.start === b.usage.start;

  for (const p of after) {
    if (!p.usage) continue;
    const was = old.get(p.pid);
    const from: Usage | null = same(was, p) ? was!.usage : null;
    const role = roles.get(p.pid)!;
    add(cpu, role.self, p.usage.self - (from?.self ?? 0));
    add(cpu, role.children, p.usage.children - (from?.children ?? 0));
    add(read, role.self, p.usage.read - (from?.read ?? 0));
    add(write, role.self, p.usage.write - (from?.write ?? 0));
  }
  // A process that ended handed its whole life to the nearest ancestor still
  // there. What it had used before was already counted then.
  for (const p of before) {
    if (!p.usage || same(p, now.get(p.pid))) continue;
    let up = old.get(p.ppid);
    while (up && !same(up, now.get(up.pid))) up = old.get(up.ppid);
    if (up)
      add(cpu, roles.get(up.pid)!.children, -p.usage.self - p.usage.children);
  }
  return { cpu, read, write };
}

/**
 * A process that ended but was not collected by its parent yet shows no
 * counters. Its last ones stay valid until the parent has them.
 */
export const carry = (before: Reading | undefined, after: Reading): Reading => {
  if (!before) return after;
  const old = new Map(before.processes.map((p) => [p.pid, p.usage]));
  return {
    ...after,
    processes: after.processes.map((p) =>
      p.usage ? p : { ...p, usage: old.get(p.pid) ?? null },
    ),
  };
};

export const ratesBetween = <K extends string>(
  before: Record<K, number>,
  after: Record<K, number>,
  ms: number,
) =>
  Object.fromEntries(
    Object.entries<number>(after).map(([key, value]) => [
      key,
      // Not a number when a counter could not be read.
      Math.max(0, Math.round(((value - before[key as K]) * 1000) / ms)) || 0,
    ]),
  ) as Record<K, number>;

export const NETTOP_SECONDS = 5;
/** Bytes one process moved in NETTOP_SECONDS. */
export type Flow = { pid: number; name: string } & Rate;

export function networkBetween(
  before: Reading,
  after: Reading,
  roles: Map<number, Role>,
  flows: readonly Flow[],
): Machine["network"] {
  const total = ratesBetween(before.net, after.net, after.at - before.at);
  const rx: Parts = {};
  const tx: Parts = {};
  for (const flow of flows) {
    const owner =
      roles.get(flow.pid)?.self ??
      // Already gone. The CLI's program file is named by its version.
      (/^\d+\.\d+\.\d+-/.test(flow.name) ? "cli" : "other");
    rx[owner] = (rx[owner] ?? 0) + flow.rx / NETTOP_SECONDS;
    tx[owner] = (tx[owner] ?? 0) + flow.tx / NETTOP_SECONDS;
  }
  const received = split(total.rx, rx);
  const sent = split(total.tx, tx);
  return {
    ...total,
    parts: byComponent((c) => ({ rx: received[c], tx: sent[c] })),
  };
}

/** Everything but the network, which is measured over its own interval. */
export function between(
  before: Reading,
  after: Reading,
  roles: Map<number, Role>,
): Pick<Machine, "clusters" | "cpu" | "memory" | "disk"> {
  const ms = after.at - before.at;
  const cores = after.cores.map((core, i) => {
    const was = before.cores[i] ?? core;
    const idle = core.idle - was.idle;
    const busy =
      core.user +
      core.nice +
      core.sys +
      core.irq -
      (was.user + was.nice + was.sys + was.irq);
    return busy + idle > 0 ? busy / (busy + idle) : 0;
  });
  const { cpu, read, write } = compare(
    before.processes,
    after.processes,
    roles,
  );
  const perSecond = (parts: Parts, by: number) =>
    Object.fromEntries(
      Object.entries(parts).map(([key, value]) => [key, value / by]),
    ) as Parts;

  let end = cores.length;
  const clusters = after.clusters.map(({ name, size }) => ({
    name,
    cores: cores
      .slice(end - size, (end -= size) + size)
      .map((n) => Math.round(n * 100) / 100),
  }));

  const memory: Parts = {};
  for (const p of after.processes) {
    const { self } = roles.get(p.pid)!;
    memory[self] = (memory[self] ?? 0) + (p.usage?.memory ?? 0);
  }
  const disk = ratesBetween(before.disk, after.disk, ms);
  const reads = split(disk.read, perSecond(read, ms / 1000));
  const writes = split(disk.write, perSecond(write, ms / 1000));
  return {
    clusters,
    cpu: split(
      cores.reduce((n, core) => n + core, 0),
      perSecond(cpu, ms),
      3,
    ),
    memory: { ...after.memory, parts: split(after.memory.used, memory) },
    disk: {
      ...disk,
      parts: byComponent((c) => ({ read: reads[c], write: writes[c] })),
    },
  };
}

export const byComponent = <A>(value: (component: Component) => A) =>
  Object.fromEntries(COMPONENTS.map((c) => [c, value(c)])) as Record<
    Component,
    A
  >;
