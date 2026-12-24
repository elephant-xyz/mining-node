// One reading of a Mac, taken by the stock perl: it can ask the kernel for the
// exact counters of a process, which Node cannot. It runs once per reading and
// ends by itself.
import { cpus, totalmem } from "node:os";
import {
  NETTOP_SECONDS,
  type Flow,
  type Process,
  type Reading,
} from "./usage.ts";

// proc_info(9) is proc_pid_rusage(); the numbers are places in rusage_info_v4:
// user, system, both again for finished children, footprint, start, disk read
// and written.
export const SCRIPT = String.raw`
use Time::HiRes "time";
open STDERR, ">", "/dev/null";
$ENV{LC_ALL} = "C";
print qx{/usr/sbin/sysctl vm.swapusage kern.memorystatus_vm_pressure_level hw.tbfrequency hw.perflevel0.name hw.perflevel0.logicalcpu hw.perflevel1.name hw.perflevel1.logicalcpu hw.perflevel2.name hw.perflevel2.logicalcpu};
print qx{/usr/bin/vm_stat}, qx{/usr/sbin/netstat -ibn};
print qx{/usr/sbin/ioreg -r -c IOBlockStorageDriver -d1 -w0};
my @ps = qx{/bin/ps -xww -o pid=,ppid=,args=};
print "at: ", time, "\n";
for (@ps) {
  my ($pid) = /(\d+)/;
  my $b = "\0" x 512;
  my $gone = syscall(336, 9, $pid + 0, 4, 0, $b, 0) < 0;
  print "p ", $gone ? "-" : join(",", (unpack "Q*", $b)[2, 3, 12, 13, 9, 10, 18, 19]), " ", $_;
}
`;

/** Not a number when nothing was found: 0 would look like a restart. */
const sum = (all: (string | undefined)[]) =>
  all.length ? all.reduce((n, one) => n + Number(one), 0) : NaN;

export function parseMac(text: string, cores = cpus()): Reading {
  const value = (name: string) =>
    new RegExp(`^${name}: (.*)$`, "m").exec(text)?.[1];
  const pageSize = Number(/page size of (\d+)/.exec(text)?.[1]);
  const pages = (name: string) =>
    pageSize * Number(new RegExp(`^${name}:\\s+(\\d+)`, "m").exec(text)?.[1]);
  // 24 MHz on Apple silicon, nanoseconds on Intel.
  const tick = 1000 / Number(value("hw.tbfrequency"));

  const processes: Process[] = [];
  for (const [, counters, pid, ppid, args] of text.matchAll(
    /^p (\S+)\s+(\d+)\s+(\d+) (.*)$/gm,
  )) {
    const n = counters === "-" ? null : counters!.split(",").map(Number);
    processes.push({
      pid: Number(pid),
      ppid: Number(ppid),
      args: args!,
      usage: n && {
        self: (n[0]! + n[1]!) * tick,
        children: (n[2]! + n[3]!) * tick,
        memory: n[4]!,
        start: n[5]!,
        read: n[6]!,
        write: n[7]!,
      },
    });
  }

  // Cards only: a VPN interface would count the same bytes again.
  const cards = text
    .matchAll(/^en\d+\*?\s+\d+\s+<Link#.*$/gm)
    .map(([row]) => row.trim().split(/\s+/))
    .toArray();
  const disks = (way: string) =>
    text
      .matchAll(new RegExp(`"Bytes \\(${way}\\)"=(\\d+)`, "g"))
      .map(([, bytes]) => bytes)
      .toArray();

  const levels = [0, 1, 2].flatMap((level) => {
    const name = value(`hw.perflevel${level}.name`);
    return name
      ? [{ name, size: Number(value(`hw.perflevel${level}.logicalcpu`)) }]
      : [];
  });
  const at = Number(value("at")) * 1000;
  const purgeable = pages("Pages purgeable");
  if (!Number.isFinite(at + tick + purgeable))
    throw Error("The system tools did not answer as expected");
  return {
    at,
    cores: cores.map((c) => c.times),
    clusters:
      levels.reduce((n, { size }) => n + size, 0) === cores.length
        ? levels
        : [{ name: "Cores", size: cores.length }],
    processes,
    memory: {
      total: totalmem(),
      used:
        pages("Anonymous pages") -
        purgeable +
        pages("Pages wired down") +
        pages("Pages occupied by compressor"),
      cached: pages("File-backed pages") + purgeable,
      swap: Number(/used = ([\d.]+)M/.exec(text)?.[1]) * 2 ** 20,
      pressure:
        { "1": "normal" as const, "2": "warning" as const }[
          value("kern.memorystatus_vm_pressure_level") ?? "1"
        ] ?? "critical",
    },
    net: {
      rx: sum(cards.map((c) => c.at(-5))),
      tx: sum(cards.map((c) => c.at(-2))),
    },
    disk: { read: sum(disks("Read")), write: sum(disks("Write")) },
  };
}

export const NETTOP =
  `-P -n -x -d -t external -L 2 -s ${NETTOP_SECONDS} -J bytes_in,bytes_out`.split(
    " ",
  );

/** The second of nettop's two samples: what moved between them. */
export const parseNettop = (text: string): Flow[] =>
  text
    .slice(text.lastIndexOf("bytes_in,bytes_out"))
    .matchAll(/^(.*)\.(\d+),(\d+),(\d+),$/gm)
    .map(([, name, pid, rx, tx]) => ({
      name: name!,
      pid: Number(pid),
      rx: Number(rx),
      tx: Number(tx),
    }))
    .toArray();
