import { once } from "node:events";
import { connect } from "node:net";
import { dirname, resolve } from "node:path";
import { showDashboard } from "./dashboard.ts";
import { runtimePorts } from "./main.ts";
import { openSettings, type SettingsStatus } from "./settings.ts";

const USAGE = `Usage: elephant-miner <command>
  status               what runs, and which files are not applied
  start <county> ...   mine with the settings in counties/<county>.yaml
  stop <county> ...    take no new work, keep all progress
  apply <county> ...   go on with the edited counties/<county>.yaml
  apply                take the shared settings of config.yaml
  dashboard            show where the dashboard is, and open it`;

// The elephant-miner command runs this in the node's working directory, see
// launcher.ts. In a checkout: npm run county -- <command>. A node with its own
// MINING_CONFIG or ports needs the same variables here.
export async function countyCommand(
  { config, ingress }: { config: string; ingress: string },
  command: string,
  counties: string[],
  log: (line: string) => void = console.log,
) {
  const { nodeId } = await (await openSettings(config)).load();
  let res: Response;
  try {
    res = await fetch(`${ingress}/NodeSettings/${nodeId}/${command}`, {
      method: "POST",
      ...(command !== "status" && {
        headers: { "content-type": "application/json" },
        body: JSON.stringify(counties),
      }),
      signal: AbortSignal.timeout(60_000),
    });
  } catch (e) {
    throw (e as Error).name === "TimeoutError"
      ? Error(
          "No answer from the node yet. It carries the command out once it runs again: check `status` then",
        )
      : Error(`Restate does not answer at ${ingress}: is the node running?`);
  }
  const answer = await res.json();
  if (!res.ok) throw Error(answer.message);
  const status = answer as SettingsStatus;
  if (!counties.length) log(`config.yaml: ${status.shared}`);
  for (const [name, c] of Object.entries(status.counties)) {
    if (counties.length ? !counties.includes(name) : command !== "status")
      continue;
    const fleet = status.fleet?.[name];
    log(
      [
        name.padEnd(20),
        c.state.padEnd(13),
        c.settings ?? "-".padEnd(16),
        `file: ${c.file}`,
        ...(fleet ? [`last pass: ${fleet}`] : []),
      ].join("  "),
    );
  }
}

if (import.meta.main) {
  if (process.env.INIT_CWD) process.chdir(process.env.INIT_CWD);
  const [command, ...counties] = process.argv.slice(2);
  if (!["start", "stop", "apply", "status", "dashboard"].includes(command)) {
    console.error(USAGE);
    process.exit(2);
  }
  const config = process.env.MINING_CONFIG ?? "config.yaml";
  try {
    if (command === "dashboard") {
      // Before the node is asked: the dashboard also works without it.
      const { dashboard } = await (await openSettings(config)).load();
      if (dashboard === false)
        throw Error("The dashboard is turned off in config.yaml");
      await showDashboard(dirname(resolve(config)));
    } else {
      const { ingress, port } = runtimePorts(process.env);
      // Restate would keep the command for whenever the node is back.
      await once(connect(port, "127.0.0.1").unref(), "connect").catch(() => {
        throw Error("The node is not running. Nothing was changed");
      });
      await countyCommand({ config, ingress }, command, counties);
    }
  } catch (e) {
    console.error(String(e));
    process.exitCode = 1;
  }
}
