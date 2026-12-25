import assert from "node:assert/strict";
import { test } from "node:test";
import { readable } from "../server/collect/machine.ts";
import { readLinux } from "../server/collect/machine/linux.ts";
import { parseMac, parseNettop } from "../server/collect/machine/mac.ts";
import {
  between,
  byComponent,
  carry,
  networkBetween,
  rolesOf,
  split,
  type Process,
  type Reading,
} from "../server/collect/machine/usage.ts";

const root = "/Volumes/Big Disk/miner"; // Not the default place, with a space.
const data = `${root}/data`;
const cli = `${data}/publish/.elephant-cli/2.19.0-335d`;
const env = { root, data, pid: 90 };

/** [pid, parent, command, own seconds, finished children's seconds] */
type Row = [number, number, string, number?, number?];
const processes = (rows: Row[]): Process[] =>
  rows.map(([pid, ppid, args, self, children = 0]) => ({
    pid,
    ppid,
    args,
    usage:
      self === undefined
        ? null
        : {
            self: self * 1000,
            children: children * 1000,
            memory: 100,
            start: pid,
            read: self * 10,
            write: 0,
          },
  }));
/** Ten cores that were half busy for `at` seconds. */
const reading = (at: number, rows: Row[]): Reading => ({
  at: at * 1000,
  cores: Array.from({ length: 10 }, () => ({
    user: at * 500,
    nice: 0,
    sys: 0,
    irq: 0,
    idle: at * 500,
  })),
  clusters: [{ name: "Cores", size: 10 }],
  processes: processes(rows),
  memory: { total: 9e3, used: 2e3, swap: 0, pressure: "normal" },
  net: { rx: 0, tx: 0 },
  disk: { read: at * 1000, write: 0 },
});
const owners = (rows: Row[]) => {
  const roles = rolesOf(processes(rows), env);
  return Object.fromEntries(rows.map(([pid]) => [pid, roles.get(pid)!.self]));
};

const app = `/usr/local/bin/node ${root}/releases/0.1.305/src/app.ts`;
const node: Row[] = [
  [1, 0, "/sbin/launchd"],
  [10, 1, `/usr/local/bin/node ${root}/bin/supervisor.mjs`],
  [20, 10, app],
];

test("finds the node's processes by folder and ancestry", () => {
  assert.deepEqual(
    owners([
      ...node,
      [21, 20, `${cli} serve --threads 18`],
      [22, 21, "/Users/x/Library/Caches/elephant-cli/mac-ocr-53a --pages 1"],
      [23, 20, app], // forked, not yet the CLI
      [26, 20, `/usr/local/bin/node ${root}/src/pack-car.ts pack a.car b`],
      [24, 20, "/usr/bin/python3 -u -c import camoucat"],
      [25, 24, "/Applications/Fox --headless"],
      [30, 1, `${root}/bin/restate-server -c ${root}/server.toml`],
      [31, 1, `/Apps/Google Chrome --user-data-dir=${root}/profiles/a`],
      [32, 31, "/Apps/Google Chrome Helper --type=gpu"],
      [40, 1, "/Apps/Google Chrome"],
      [41, 1, "/usr/local/bin/node /elsewhere/src/app.ts"],
      [42, 1, "/opt/restate-server -c /elsewhere/server.toml"],
      [90, 1, "node dist/server/main.js"],
      [91, 90, "/usr/bin/nettop -P"],
    ]),
    {
      1: "other",
      10: "node",
      20: "node",
      21: "cli",
      22: "cli",
      23: "cli",
      24: "browser",
      25: "browser",
      26: "node",
      30: "restate",
      31: "browser",
      32: "browser",
      40: "other",
      41: "other",
      42: "other",
      90: "dashboard",
      91: "dashboard",
    },
  );
  // Started by hand from a checkout, on any machine.
  assert.deepEqual(
    owners([
      [50, 1, "node src/app.ts"],
      [51, 50, `${cli} serve`],
    ]),
    { 50: "node", 51: "cli" },
  );
});

test("counts short-lived children once and nothing twice", () => {
  const cpu = (before: Reading, after: Reading) =>
    between(before, after, rolesOf(after.processes, env)).cpu;
  const none = { node: 0, restate: 0, browser: 0, dashboard: 0 };
  const start = reading(100, [
    [10, 1, `node ${root}/bin/supervisor.mjs`, 5, 9000],
    [20, 10, app, 100, 500],
    [21, 20, `${cli} --json transform`, 6],
    [22, 21, "/c/elephant-cli/mac-ocr-1 -", 4],
  ]);
  // The transform ended after 10 + 7 seconds, 10 of them counted before; a
  // whole other one of 3 seconds came and went unseen. The node used 2.
  const end = reading(110, [
    [10, 1, `node ${root}/bin/supervisor.mjs`, 5, 9000],
    [20, 10, app, 102, 520],
  ]);
  assert.deepEqual(cpu(start, end), { ...none, cli: 1, node: 0.2, other: 3.8 });

  // Ended, but its parent does not know yet: nothing is lost or invented.
  const zombie = carry(
    start,
    reading(110, [
      [10, 1, `node ${root}/bin/supervisor.mjs`, 5, 9000],
      [20, 10, app, 100, 500],
      [21, 20, "<defunct>"],
      [22, 21, "<defunct>"],
    ]),
  );
  assert.equal(cpu(start, zombie).cli, 0);
  const collected = { ...end, at: 120_000, cores: reading(120, []).cores };
  assert.equal(cpu(zombie, collected).cli, 1);

  // An update restarts the node: its former life lands in the supervisor.
  const updated = reading(110, [
    [10, 1, `node ${root}/bin/supervisor.mjs`, 5, 9700],
    [60, 10, app, 3, 1],
  ]);
  assert.deepEqual(cpu(start, updated), {
    ...none,
    cli: 0.1,
    node: 0.3,
    other: 4.6,
  });
});

test("parts always add up to the total", () => {
  const parts = between(
    reading(0, []),
    reading(10, [
      [20, 1, app, 10],
      [30, 1, `${root}/bin/restate-server -c ${root}/a`, 5],
    ]),
    rolesOf(
      processes([
        [20, 1, app],
        [30, 1, `${root}/bin/restate-server -c ${root}/a`],
      ]),
      env,
    ),
  );
  assert.deepEqual(parts.memory.parts, {
    cli: 0,
    node: 100,
    restate: 100,
    browser: 0,
    dashboard: 0,
    other: 1800,
  });
  assert.equal(parts.disk.read, 1000);
  assert.deepEqual(parts.disk.parts.node, { read: 10, write: 0 });
  assert.deepEqual(parts.disk.parts.other, { read: 985, write: 0 });
  const later = { ...reading(10, []), net: { rx: 10_000, tx: 500 } };
  const network = networkBetween(
    reading(0, []),
    later,
    rolesOf(processes(node), env),
    [
      { pid: 20, name: "node", rx: 500, tx: 0 },
      { pid: 77, name: "2.19.0-335df1a8", rx: 2000, tx: 0 }, // Gone by now.
      { pid: 78, name: "curl", rx: 100, tx: 0 },
    ],
  );
  assert.deepEqual([network.rx, network.tx], [1000, 50]);
  assert.deepEqual(network.parts.node, { rx: 100, tx: 0 });
  assert.deepEqual(network.parts.cli, { rx: 400, tx: 0 });
  assert.deepEqual(network.parts.other, { rx: 500, tx: 50 });
  // Measured moments apart, parts can exceed the total a little.
  assert.deepEqual(split(90, { cli: 75, node: 25 }), {
    cli: 68,
    node: 23,
    restate: 0,
    browser: 0,
    dashboard: 0,
    other: 0,
  });
});

const macText = (
  tick: string,
  levels: string,
) => `vm.swapusage: total = 3584.00M  used = 2186.50M  free = 1397.50M  (encrypted)
kern.memorystatus_vm_pressure_level: 2
hw.tbfrequency: ${tick}
${levels}Mach Virtual Memory Statistics: (page size of 16384 bytes)
Pages wired down:                                 10.
Pages purgeable:                                   2.
File-backed pages:                                30.
Anonymous pages:                                  20.
Pages stored in compressor:                      900.
Pages occupied by compressor:                      5.
Name       Mtu   Network       Address            Ipkts Ierrs     Ibytes    Opkts Oerrs     Obytes  Coll
lo0        16384 <Link#1>                      152045878     0 496347160199 152045878     0 496347160199     0
en0        1500  <Link#8>    02:00:00:00:00:00       10     0       1000       20     0        200     0
en0        1500  192.168.1     192.168.1.7           10     -       1000       20     -        200     -
en7*       1500  <Link#11>   02:00:00:00:00:00        1     0          5        2     0          6     0
utun4      1280  <Link#21>                            9     0        900        9     0        900     0
    "Statistics" = {"Bytes (Read)"=100,"Operations (Read)"=7,"Bytes (Write)"=300}
    "Statistics" = {"Bytes (Write)"=1,"Bytes (Read)"=2}
at: 1766620800.5
p 24000000,12000000,48000000,0,4096,77,11,22   733     1 /x/bin/restate-server -c /x/server.toml
p -   734     1 (node)
`;
const core = { user: 1, nice: 0, sys: 0, irq: 0, idle: 0 };

test("reads a Mac with two kinds of cores", () => {
  const cores = [1, 2, 3].map((user) => ({
    model: "",
    speed: 0,
    times: { ...core, user },
  }));
  const mac = parseMac(
    macText(
      "24000000",
      "hw.perflevel0.name: Super\nhw.perflevel0.logicalcpu: 1\nhw.perflevel1.name: Performance\nhw.perflevel1.logicalcpu: 2\n",
    ),
    cores,
  );
  assert.equal(mac.at, 1766620800500);
  assert.deepEqual(mac.processes, [
    {
      pid: 733,
      ppid: 1,
      args: "/x/bin/restate-server -c /x/server.toml",
      usage: {
        self: 1500,
        children: 2000,
        memory: 4096,
        start: 77,
        read: 11,
        write: 22,
      },
    },
    { pid: 734, ppid: 1, args: "(node)", usage: null },
  ]);
  const { total: _, ...memory } = mac.memory;
  assert.deepEqual(memory, {
    used: 33 * 16384,
    swap: 2186.5 * 1048576,
    pressure: "warning",
  });
  assert.deepEqual(mac.net, { rx: 1005, tx: 206 });
  assert.deepEqual(mac.disk, { read: 102, write: 301 });

  // The last core is the fast one and comes first.
  const later = {
    ...mac,
    at: mac.at + 1000,
    cores: [
      { ...core, user: 1, idle: 10 },
      { ...core, user: 7, idle: 5 },
      { ...core, user: 13, idle: 0 },
    ],
  };
  const roles = rolesOf(mac.processes, env);
  assert.deepEqual(between(mac, later, roles).clusters, [
    { name: "Super", cores: [1] },
    { name: "Performance", cores: [0, 0.5] },
  ]);

  assert.throws(() => parseMac("", cores), /did not answer/);

  const intel = parseMac(macText("1000000000", ""), cores);
  assert.equal(intel.processes[0]!.usage!.self, 36);
  assert.deepEqual(intel.clusters, [{ name: "Cores", size: 3 }]);
});

test("sends no more digits than the page shows", () => {
  const parts = <T>(value: T) => byComponent(() => value);
  const exact = {
    at: 1_798_157_580_432,
    clusters: [{ name: "Super", cores: [0.87, 0.334] }],
    cpu: parts(0.0234),
    memory: {
      total: 64 * 2 ** 30,
      used: 17_123_456_789,
      swap: 0,
      pressure: "normal" as const,
      parts: parts(156_789_012),
    },
    network: { rx: 1234, tx: 0, parts: parts({ rx: 0.44, tx: 98_765_432 }) },
    disk: { read: 15, write: 1e6, parts: parts({ read: 15, write: 1e6 }) },
  };
  const before = structuredClone(exact);
  assert.deepEqual(readable(exact), {
    ...exact,
    at: 1_798_157_580_000,
    clusters: [{ name: "Super", cores: [0.88, 0.34] }],
    cpu: parts(0.02),
    memory: { ...exact.memory, used: 17_100_000_000, parts: parts(160e6) },
    network: { rx: 1200, tx: 0, parts: parts({ rx: 0.44, tx: 99e6 }) },
  });
  // The history gets these.
  assert.deepEqual(exact, before);
});

test("reads the second sample of nettop", () => {
  assert.deepEqual(
    parseNettop(
      ",bytes_in,bytes_out,\nnode.7,999,999,\n,bytes_in,bytes_out,\n2.18.0-d1e7bc85.19619,2669401,87431,\nGoogle Chrome H.8,1,2,\n",
    ),
    [
      { name: "2.18.0-d1e7bc85", pid: 19619, rx: 2669401, tx: 87431 },
      { name: "Google Chrome H", pid: 8, rx: 1, tx: 2 },
    ],
  );
});

test(
  "sees its own work on Linux",
  { skip: process.platform !== "linux" },
  () => {
    const before = readLinux();
    // Half a second of the processor, however long a busy machine takes for it.
    const start = process.cpuUsage();
    for (let used = 0; used < 500_000;) {
      const { user, system } = process.cpuUsage(start);
      used = user + system;
    }
    const after = readLinux();
    const seen = between(
      before,
      after,
      rolesOf(after.processes, { ...env, pid: process.pid }),
    );
    const ms = seen.cpu.dashboard * (after.at - before.at);
    assert.ok(ms > 350, `${ms} ms of 500`);
    assert.ok(seen.memory.parts.dashboard > 10e6);
    assert.ok(seen.memory.used < seen.memory.total);
  },
);
