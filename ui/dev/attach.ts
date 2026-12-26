// Looks at a node on another machine without releasing or installing anything:
//
//   node dev/attach.ts <ssh host> [--port 18888] [--name attach]
//
// Copies the built server to a temporary folder there, runs it at low priority
// and for reading only, and forwards its port to this computer. Ends with
// Ctrl-C; the folder keeps only the history it collected.
import { execFileSync, spawn } from "node:child_process";
import { parseArgs } from "node:util";

const { values, positionals } = parseArgs({
  allowPositionals: true,
  options: {
    port: { type: "string", default: "18888" },
    name: { type: "string", default: "attach" },
    node: { type: "string" },
  },
});
// The installation's own, or Homebrew's on one from before it had that.
const NODES =
  '"$HOME/.local/share/elephant-miner/node/bin/node" /opt/homebrew/opt/node@24/bin/node /usr/local/opt/node@24/bin/node /opt/homebrew/bin/node';
const [host] = positionals;
if (!host || !/^\d+$/.test(values.port) || !/^[a-z0-9-]+$/.test(values.name))
  throw Error("Usage: node dev/attach.ts <ssh host> [--port N] [--name slug]");

const cwd = new URL("..", import.meta.url).pathname;
const out = `dist/${values.name}`; // Its own, so several can be built at once.
for (const [part, config] of [
  ["page", "vite.config.ts"],
  ["page", "vite.tv.config.ts"],
  ["server", "vite.server.config.ts"],
])
  execFileSync(
    "npx",
    ["vite", "build", "--config", config!, "--outDir", `${out}/${part}`],
    { cwd, stdio: ["ignore", "ignore", "inherit"] },
  );
const folder = `/tmp/mining-dashboard-${values.name}`;
const bundle = execFileSync("tar", ["-czf", "-", "-C", out, "."], {
  cwd,
  maxBuffer: 1e9,
});
execFileSync(
  "ssh",
  [
    host,
    `mkdir -p -m 700 ${folder} ${folder}/dist && tar -xzf - -C ${folder}/dist`,
  ],
  { input: bundle },
);
// Every start is a version of its own, so that open pages load the new build.
// A tunnel to a dashboard that is installed there could change things. On a
// port that is taken this one ends, and the tunnel with it.
const port = 20_000 + Math.floor(Math.random() * 20_000);
// The remote server dies with its input, so a lost connection leaves nothing.
const script = `
for node in ${values.node ? `"${values.node}"` : NODES}; do command -v "$node" >/dev/null && break; done
DASHBOARD_READ_ONLY=true DASHBOARD_PUBLIC_PORT=0 DASHBOARD_PORT=${port} \
DASHBOARD_DATA=${folder}/data DASHBOARD_VERSION=attached-${Date.now().toString(36)} \
nice -n 10 "$node" ${folder}/dist/server/main.js </dev/null & pid=$!
exec 3<&0; (cat <&3; kill $pid) >/dev/null 2>&1 &
wait $pid; rm -rf ${folder}/dist`;
const ssh = spawn(
  "ssh",
  [
    "-o",
    "ExitOnForwardFailure=yes",
    "-L",
    `127.0.0.1:${values.port}:127.0.0.1:${port}`,
    host,
    `bash -c '${script}'`,
  ],
  { stdio: ["pipe", "inherit", "inherit"] },
);
console.log(`http://localhost:${values.port} shows ${host}`);
process.once("SIGINT", () => ssh.stdin.end());
process.once("SIGTERM", () => ssh.stdin.end());
ssh.once("exit", (code) => process.exit(code ?? 0));
