// One reading of a Linux machine, straight from /proc.
import { readdirSync, readFileSync } from "node:fs";
import { cpus } from "node:os";
import type { Process, Reading } from "./usage.ts";

const proc = (path: string) => {
  try {
    return readFileSync(`/proc/${path}`, "utf8");
  } catch {
    return ""; // The process ended, or belongs to somebody else.
  }
};
const TICK = 10; // Milliseconds; every Linux build Node supports uses 100 Hz.
const PAGE = 4096;

export function readLinux(): Reading {
  const processes: Process[] = [];
  for (const pid of readdirSync("/proc")) {
    if (!/^\d+$/.test(pid)) continue;
    const stat = proc(`${pid}/stat`);
    if (!stat) continue;
    // The name before the last ")" may hold anything, spaces included.
    const f = stat
      .slice(stat.lastIndexOf(")") + 2)
      .split(" ")
      .map(Number);
    const io = proc(`${pid}/io`);
    const bytes = (key: string) =>
      Number(new RegExp(`^${key}: (\\d+)`, "m").exec(io)?.[1] ?? 0);
    processes.push({
      pid: Number(pid),
      ppid: f[1]!,
      args: proc(`${pid}/cmdline`).replaceAll("\0", " ").trim(),
      usage: {
        self: (f[11]! + f[12]!) * TICK,
        children: (f[13]! + f[14]!) * TICK,
        start: f[19]!,
        memory: f[21]! * PAGE,
        read: bytes("read_bytes"),
        write: bytes("write_bytes"),
      },
    });
  }

  const memory = proc("meminfo");
  const kb = (key: string) =>
    1024 * Number(new RegExp(`^${key}:\\s+(\\d+)`, "m").exec(memory)?.[1] ?? 0);
  const available = kb("MemAvailable");
  const stalled = (who: string) =>
    Number(
      new RegExp(`${who} avg10=([\\d.]+)`).exec(proc("pressure/memory"))?.[1] ??
        0,
    );

  // Cards and whole disks only: bridges, tunnels, partitions and encrypted
  // volumes would count the same bytes again.
  const net = { rx: 0, tx: 0 };
  for (const [, rx, tx] of proc("net/dev").matchAll(
    /^\s*(?:en|eth|wl)\w*:\s*(\d+)(?:\s+\d+){7}\s+(\d+)/gm,
  )) {
    net.rx += Number(rx);
    net.tx += Number(tx);
  }
  const disk = { read: 0, write: 0 };
  for (const [, read, write] of proc("diskstats").matchAll(
    /^\s*\d+\s+\d+\s+(?:sd[a-z]+|vd[a-z]+|nvme\d+n\d+|mmcblk\d+) \d+ \d+ (\d+) \d+ \d+ \d+ (\d+)/gm,
  )) {
    disk.read += Number(read) * 512;
    disk.write += Number(write) * 512;
  }

  const cores = cpus();
  return {
    at: Date.now(),
    cores: cores.map((c) => c.times),
    clusters: [{ name: "Cores", size: cores.length }],
    processes,
    memory: {
      total: kb("MemTotal"),
      used: kb("MemTotal") - available,
      cached: available - kb("MemFree"),
      swap: kb("SwapTotal") - kb("SwapFree"),
      // Share of the last ten seconds in which work waited for memory.
      pressure:
        stalled("full") >= 10
          ? "critical"
          : stalled("some") >= 10
            ? "warning"
            : "normal",
    },
    net,
    disk,
  };
}
